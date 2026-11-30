package sampler

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// ClockFormat identifies how a sample's node timestamp was produced. The
// caliber is always carried by this explicit marker — on the wire, in frames,
// and in checkpoints — never inferred from the numeric magnitude of a
// timestamp, because a small nanosecond value and a large millisecond value
// are both plausible during an upgrade window.
type ClockFormat string

const (
	// ClockFormatV1Millis is the legacy agent: a millisecond node clock with
	// no clock anchor. The reading is a truncated (or rounded) millisecond,
	// so it must never be treated as an exact nanosecond instant.
	ClockFormatV1Millis ClockFormat = "v1_millis"
	// ClockFormatV2Anchor is the current agent: a nanosecond node clock
	// calibrated against a clock anchor epoch.
	ClockFormatV2Anchor ClockFormat = "v2_anchor_nanos"
)

// MillisQuantization is the honesty floor added to the uncertainty of a v1
// millisecond reading. The true instant lies within one millisecond of the
// reported value; reporting it as an exact nanosecond timestamp would
// fabricate precision the old agent never had.
const MillisQuantization = time.Millisecond

// OrDefault maps the zero value to the current caliber. Data written before
// clock formats existed is entirely v2, so an empty marker means v2.
func (f ClockFormat) OrDefault() ClockFormat {
	if f == "" {
		return ClockFormatV2Anchor
	}
	return f
}

func (f ClockFormat) Valid() bool {
	switch f.OrDefault() {
	case ClockFormatV1Millis, ClockFormatV2Anchor:
		return true
	}
	return false
}

// V1Sample is the legacy agent wire format: millisecond node clock, microsecond
// CPU counter, no clock anchor epoch. It is decoded by field presence
// (observed_millis), never by guessing units from the value. The agent does
// not send a batch id; the service stamps the envelope id onto the frame
// record so a replay can rebuild a canonical sample from the frame alone.
type V1Sample struct {
	Node            string `json:"node"`
	CgroupID        uint64 `json:"cgroup_id"`
	ObservedMillis  int64  `json:"observed_millis"`
	CPUUsageMicros  uint64 `json:"cpu_usage_micros"`
	MemoryBytes     uint64 `json:"memory_bytes"`
	WorkingSetBytes uint64 `json:"working_set_bytes"`
	OOMEvents       uint64 `json:"oom_events"`
	Sequence        uint64 `json:"sequence"`
	BatchID         string `json:"batch_id,omitempty"`
	AgentVersion    string `json:"agent_version"`
}

func (v V1Sample) Validate() error {
	if strings.TrimSpace(v.Node) == "" {
		return errors.New("sample node is required")
	}
	if v.CgroupID == 0 {
		return errors.New("sample cgroup id must be non-zero")
	}
	if v.ObservedMillis <= 0 {
		return errors.New("observed millis must be positive")
	}
	if v.Sequence == 0 {
		return errors.New("sequence must be non-zero")
	}
	if v.WorkingSetBytes > v.MemoryBytes && v.MemoryBytes != 0 {
		return errors.New("working set cannot exceed memory usage")
	}
	return nil
}

// Upgrade converts the legacy reading into the canonical raw sample. The
// conversion is exact in both directions (millis and micros are sub-units of
// the canonical nanos) and stamps the explicit v1 clock caliber so downstream
// calibration adds the quantization floor instead of faking nanosecond
// precision.
func (v V1Sample) Upgrade() RawSample {
	observed := time.UnixMilli(v.ObservedMillis).UTC()
	return RawSample{
		Node:            v.Node,
		CgroupID:        v.CgroupID,
		ObservedAt:      observed,
		ReceivedAt:      observed,
		CPUUsageNanos:   v.CPUUsageMicros * 1000,
		MemoryBytes:     v.MemoryBytes,
		WorkingSetBytes: v.WorkingSetBytes,
		OOMEvents:       v.OOMEvents,
		Sequence:        v.Sequence,
		BatchID:         v.BatchID,
		AgentVersion:    v.AgentVersion,
		ClockFormat:     ClockFormatV1Millis,
	}
}

// V1Batch is the legacy agent batch envelope. Samples carry no batch id; the
// upgrade stamps the envelope id onto each one.
type V1Batch struct {
	Node      string     `json:"node"`
	ID        string     `json:"id"`
	FirstSeq  uint64     `json:"first_sequence"`
	LastSeq   uint64     `json:"last_sequence"`
	Samples   []V1Sample `json:"samples"`
	Final     bool       `json:"final"`
	CreatedAt time.Time  `json:"created_at"`
}

func (b V1Batch) Validate() error {
	if strings.TrimSpace(b.Node) == "" || strings.TrimSpace(b.ID) == "" {
		return errors.New("batch node and id are required")
	}
	if len(b.Samples) == 0 {
		return errors.New("batch must contain samples")
	}
	if b.FirstSeq == 0 || b.LastSeq < b.FirstSeq {
		return errors.New("invalid batch sequence range")
	}
	seen := make(map[uint64]struct{}, len(b.Samples))
	for _, sample := range b.Samples {
		if err := sample.Validate(); err != nil {
			return err
		}
		if sample.Node != b.Node {
			return errors.New("sample identity does not match batch")
		}
		if sample.Sequence < b.FirstSeq || sample.Sequence > b.LastSeq {
			return errors.New("sample sequence is outside declared range")
		}
		if _, exists := seen[sample.Sequence]; exists {
			return fmt.Errorf("duplicate sequence %d inside batch", sample.Sequence)
		}
		seen[sample.Sequence] = struct{}{}
	}
	return nil
}

// Upgrade converts the whole batch to the canonical form with explicit v1
// clock calibers on every sample.
func (b V1Batch) Upgrade() Batch {
	samples := make([]RawSample, len(b.Samples))
	for i, sample := range b.Samples {
		samples[i] = sample.Upgrade()
		samples[i].BatchID = b.ID
	}
	return Batch{
		Node:      b.Node,
		ID:        b.ID,
		FirstSeq:  b.FirstSeq,
		LastSeq:   b.LastSeq,
		Samples:   samples,
		Final:     b.Final,
		CreatedAt: b.CreatedAt,
	}
}
