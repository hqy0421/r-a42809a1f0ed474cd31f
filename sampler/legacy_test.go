package sampler

import (
	"strings"
	"testing"
	"time"
)

func TestV1UpgradeIsExactAndCarriesExplicitCaliber(t *testing.T) {
	legacy := V1Sample{
		Node: "node-a", CgroupID: 55, ObservedMillis: 1796004001234,
		CPUUsageMicros: 2500000, MemoryBytes: 1024, WorkingSetBytes: 512,
		OOMEvents: 3, Sequence: 7, BatchID: "legacy-1", AgentVersion: "agent-0.9",
	}
	raw := legacy.Upgrade()
	if raw.ClockFormat != ClockFormatV1Millis {
		t.Fatalf("upgrade must stamp the v1 caliber, got %q", raw.ClockFormat)
	}
	if raw.BatchID != "legacy-1" {
		t.Fatalf("batch id must carry through the upgrade, got %q", raw.BatchID)
	}
	if raw.ObservedAt != time.UnixMilli(1796004001234).UTC() {
		t.Fatalf("observed %s", raw.ObservedAt)
	}
	if raw.CPUUsageNanos != 2500000000 {
		t.Fatalf("cpu nanos %d", raw.CPUUsageNanos)
	}
	if raw.ClockAnchorEpoch != 0 {
		t.Fatalf("v1 samples must not gain an anchor epoch, got %d", raw.ClockAnchorEpoch)
	}
	if err := raw.Validate(); err != nil {
		t.Fatalf("upgraded sample must validate: %v", err)
	}
}

func TestClockFormatValidationRejectsContradictions(t *testing.T) {
	base := RawSample{
		Node: "n", CgroupID: 1, ObservedAt: time.Now().UTC(), ReceivedAt: time.Now().UTC(),
		Sequence: 1, BatchID: "b",
	}
	withEpoch := base
	withEpoch.ClockFormat = ClockFormatV1Millis
	withEpoch.ClockAnchorEpoch = 3
	if err := withEpoch.Validate(); err == nil || !strings.Contains(err.Error(), "anchor epoch") {
		t.Fatalf("v1 sample with anchor epoch must be rejected, got %v", err)
	}
	unknown := base
	unknown.ClockFormat = ClockFormat("nanos_v3")
	if err := unknown.Validate(); err == nil {
		t.Fatal("unknown clock format must be rejected")
	}
	v2 := base
	v2.ClockFormat = ClockFormatV2Anchor
	v2.ClockAnchorEpoch = 3
	if err := v2.Validate(); err != nil {
		t.Fatalf("anchored v2 sample must validate: %v", err)
	}
}

func TestV1BatchValidatesAndUpgrades(t *testing.T) {
	batch := V1Batch{
		Node: "node-a", ID: "legacy-1", FirstSeq: 4, LastSeq: 5, Final: true,
		Samples: []V1Sample{
			{Node: "node-a", CgroupID: 55, ObservedMillis: 1796004003000, CPUUsageMicros: 3000000, Sequence: 4},
			{Node: "node-a", CgroupID: 55, ObservedMillis: 1796004004000, CPUUsageMicros: 4000000, Sequence: 5},
		},
	}
	if err := batch.Validate(); err != nil {
		t.Fatal(err)
	}
	upgraded := batch.Upgrade()
	if err := upgraded.Validate(); err != nil {
		t.Fatalf("upgraded batch must validate: %v", err)
	}
	for _, sample := range upgraded.Samples {
		if sample.BatchID != "legacy-1" || sample.ClockFormat != ClockFormatV1Millis {
			t.Fatalf("upgrade must stamp batch id and caliber: %#v", sample)
		}
	}
	dup := batch
	dup.Samples[1].Sequence = 4
	if err := dup.Validate(); err == nil {
		t.Fatal("duplicate sequence must be rejected")
	}
	foreign := batch
	foreign.Samples[0].Node = "node-b"
	if err := foreign.Validate(); err == nil {
		t.Fatal("sample from another node must be rejected")
	}
}
