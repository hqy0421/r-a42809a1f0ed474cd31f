package sampler

import (
	"testing"
	"time"

	"metricferry/identity"
)

func setupReceiver(t *testing.T, uncertainty time.Duration) (*Receiver, *ClockSet, time.Time) {
	t.Helper()
	registry := identity.NewRegistry()
	clocks := NewClockSet(250, 2*time.Minute)
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	if _, err := clocks.Add(ClockAnchor{Node: "node-a", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: uncertainty}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := registry.Register(identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 1}, Name: "app", StartedAt: base,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-a", PodName: "app-1", ControllerUID: "ctl-a", ControllerName: "deploy", ContainerName: "app"},
	}); err != nil {
		t.Fatal(err)
	}
	return NewReceiver(registry, clocks), clocks, base
}

// A v1 millisecond reading must surface its quantization: the adjudicated
// uncertainty is the calibrated uncertainty plus one whole millisecond, never
// the fake nanosecond exactness of the raw value.
func TestV1SampleCarriesQuantizationFloor(t *testing.T) {
	receiver, _, base := setupReceiver(t, time.Millisecond)
	legacy := V1Batch{
		Node: "node-a", ID: "legacy-1", FirstSeq: 1, LastSeq: 1, Final: true,
		Samples: []V1Sample{{Node: "node-a", CgroupID: 55, ObservedMillis: base.Add(time.Second).UnixMilli(), CPUUsageMicros: 1000, Sequence: 1}},
	}
	result := receiver.Ingest(legacy.Upgrade())
	if len(result.Accepted) != 1 {
		t.Fatalf("accepted %d rejected %#v", len(result.Accepted), result.Rejected)
	}
	got := result.Accepted[0]
	if got.ClockFormat != ClockFormatV1Millis {
		t.Fatalf("caliber %q", got.ClockFormat)
	}
	// anchor 1ms + drift(1s at 250ppm = 250µs) + 1ms quantization floor
	if want := 2250 * time.Microsecond; got.Uncertainty != want {
		t.Fatalf("uncertainty %s, want %s", got.Uncertainty, want)
	}
	if got.ClusterTime != base.Add(time.Second) {
		t.Fatalf("cluster time %s", got.ClusterTime)
	}
}

func TestV2SampleKeepsAnchoredPrecision(t *testing.T) {
	receiver, _, base := setupReceiver(t, time.Millisecond)
	batch := Batch{
		Node: "node-a", ID: "b1", FirstSeq: 1, LastSeq: 1, Final: true,
		Samples: []RawSample{{
			Node: "node-a", CgroupID: 55, ObservedAt: base.Add(time.Second), ReceivedAt: base.Add(time.Second),
			Sequence: 1, BatchID: "b1", ClockAnchorEpoch: 1, ClockFormat: ClockFormatV2Anchor,
		}},
	}
	result := receiver.Ingest(batch)
	if len(result.Accepted) != 1 {
		t.Fatalf("accepted %d", len(result.Accepted))
	}
	got := result.Accepted[0]
	if got.ClockFormat != ClockFormatV2Anchor {
		t.Fatalf("caliber %q", got.ClockFormat)
	}
	// anchor 1ms + drift 250µs, no quantization floor
	if want := 1250 * time.Microsecond; got.Uncertainty != want {
		t.Fatalf("uncertainty %s, want %s", got.Uncertainty, want)
	}
}

// Re-adjudicating a raw v1 reading against the same clock and identity state
// must reproduce the live verdict field for field; that is what makes mixed
// replay stable.
func TestReplayReproducesLiveAdjudication(t *testing.T) {
	receiver, _, base := setupReceiver(t, time.Millisecond)
	raw := V1Sample{Node: "node-a", CgroupID: 55, ObservedMillis: base.Add(2 * time.Second).UnixMilli(), CPUUsageMicros: 2000, Sequence: 1}.Upgrade()
	raw.BatchID = "legacy-1"
	live := receiver.Ingest(Batch{Node: "node-a", ID: "legacy-1", FirstSeq: 1, LastSeq: 1, Samples: []RawSample{raw}, Final: true})
	if len(live.Accepted) != 1 {
		t.Fatalf("accepted %d", len(live.Accepted))
	}
	fresh, _, _ := setupReceiver(t, time.Millisecond)
	replayed, err := fresh.Replay(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := live.Accepted[0]
	if replayed.ClusterTime != want.ClusterTime || replayed.Uncertainty != want.Uncertainty ||
		replayed.CalibrationVer != want.CalibrationVer || replayed.ClockFormat != want.ClockFormat ||
		replayed.Instance != want.Instance {
		t.Fatalf("replay diverged:\nlive    %#v\nreplayed %#v", want, replayed)
	}
	if !replayed.Replay {
		t.Fatal("replayed sample must be marked as replay")
	}
}
