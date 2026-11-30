package sampler

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// Versions interleave during upgrade and rollback; the log must accept v1
// frames before, between, and after v2 frames with one continuous sequence.
func TestFrameLogMixedVersionsSurviveRollback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "samples.mfr")
	log, err := OpenFrameLog(path)
	if err != nil {
		t.Fatal(err)
	}
	appendV2 := func(value map[string]any) {
		t.Helper()
		if _, err := log.Append(FrameSample, value); err != nil {
			t.Fatal(err)
		}
	}
	appendV1 := func(value map[string]any) {
		t.Helper()
		if _, err := log.AppendV1(FrameSample, value); err != nil {
			t.Fatal(err)
		}
	}
	appendV2(map[string]any{"n": 1}) // upgrade begins on a v2-only log
	appendV2(map[string]any{"n": 2}) //
	appendV1(map[string]any{"n": 3}) // old agent still writing after upgrade
	appendV2(map[string]any{"n": 4}) //
	appendV1(map[string]any{"n": 5}) // rollback: old frames keep appending
	if log.Position().Sequence != 5 {
		t.Fatalf("sequence %d", log.Position().Sequence)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	frames, valid, err := ReadFrames(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	wantVersions := []byte{2, 2, 1, 2, 1}
	if len(frames) != len(wantVersions) {
		t.Fatalf("frames %d", len(frames))
	}
	for i, frame := range frames {
		if frame.Version != wantVersions[i] {
			t.Fatalf("frame %d version %d, want %d", i, frame.Version, wantVersions[i])
		}
		if frame.Sequence != uint64(i+1) {
			t.Fatalf("frame %d sequence %d", i, frame.Sequence)
		}
	}
	// Reopening a mixed log must not force a version choice; old frames can
	// still be appended and the sequence continues.
	reopened, err := OpenFrameLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	position, err := reopened.AppendV1(FrameSample, map[string]any{"n": 6})
	if err != nil {
		t.Fatal(err)
	}
	if position.Sequence != 6 || position.Offset != valid {
		t.Fatalf("position %#v valid %d", position, valid)
	}
}

// The version byte and the magic are one explicit marker; a frame that
// disagrees with itself is corrupt, not "probably the other format".
func TestFrameLogRejectsMismatchedVersionByte(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header []byte
	}{
		{"v2 magic v1 byte", []byte{'M', 'F', 'R', '2', 1}},
		{"v1 magic v2 byte", []byte{'M', 'F', 'R', '1', 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "samples.mfr")
			if err := os.WriteFile(path, tc.header, 0o640); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenFrameLog(path); err == nil {
				t.Fatal("expected corrupt-marker error")
			}
		})
	}
}

// Format dispatch is by the frame's version marker alone. A v1 payload whose
// millisecond value is tiny and a v2 payload whose nanosecond instant is the
// same wall-clock moment must each decode under their own semantics.
func TestFrameVersionDispatchIgnoresPayloadMagnitude(t *testing.T) {
	path := filepath.Join(t.TempDir(), "samples.mfr")
	log, err := OpenFrameLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if _, err := log.AppendV1(FrameSample, V1Sample{Node: "n", CgroupID: 1, ObservedMillis: 1000, Sequence: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(FrameSample, map[string]any{"observed_at": "1970-01-01T00:00:01Z"}); err != nil {
		t.Fatal(err)
	}
	frames, _, err := ReadFrames(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	if frames[0].Version != FrameVersionV1 || frames[1].Version != FrameVersionV2 {
		t.Fatalf("versions %d,%d", frames[0].Version, frames[1].Version)
	}
	var legacy V1Sample
	if err := json.Unmarshal(frames[0].Payload, &legacy); err != nil {
		t.Fatal(err)
	}
	if got := legacy.Upgrade().ObservedAt.Unix(); got != 1 {
		t.Fatalf("v1 reading decoded as %ds after epoch", got)
	}
}
