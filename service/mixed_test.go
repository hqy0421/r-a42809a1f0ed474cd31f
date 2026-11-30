package service

import (
	"testing"
	"time"

	"metricferry/aggregate"
	"metricferry/identity"
	"metricferry/sampler"
)

func openAt(t *testing.T, dir string) *Service {
	t.Helper()
	svc, err := Open(DefaultConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func registerNodeA(t *testing.T, svc *Service, base time.Time) {
	t.Helper()
	if err := svc.AddClock(sampler.ClockAnchor{Node: "node-a", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	_, err := svc.RegisterInstance(identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 1}, Name: "app", StartedAt: base,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-a", PodName: "app-1", ControllerUID: "ctl-a", ControllerName: "deploy", ContainerName: "app"},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func legacyBatchFor(node string, cgroup uint64, base time.Time, id string, firstSeq uint64, cpuMicros ...uint64) sampler.V1Batch {
	samples := make([]sampler.V1Sample, len(cpuMicros))
	for i, cpu := range cpuMicros {
		seq := firstSeq + uint64(i)
		samples[i] = sampler.V1Sample{
			Node: node, CgroupID: cgroup, ObservedMillis: base.Add(time.Duration(seq-1) * time.Second).UnixMilli(),
			CPUUsageMicros: cpu, MemoryBytes: 1024 + seq, WorkingSetBytes: 800, Sequence: seq, AgentVersion: "agent-0.9",
		}
	}
	return sampler.V1Batch{Node: node, ID: id, FirstSeq: firstSeq, LastSeq: firstSeq + uint64(len(cpuMicros)) - 1, Samples: samples, Final: true}
}

func frameVersions(t *testing.T, svc *Service) []byte {
	t.Helper()
	frames, err := svc.InspectLog()
	if err != nil {
		t.Fatal(err)
	}
	versions := make([]byte, len(frames))
	for i, frame := range frames {
		versions[i] = frame.Version
	}
	return versions
}

func equalVersions(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// compareStability asserts the adjudicated outcomes that must survive a
// replay: query verdicts and the interval record. Wall-clock fields of the
// processing act itself (CalculatedAt, CreatedAt) are excluded on purpose.
func compareStability(t *testing.T, live, recovered aggregate.Result, liveIntervals, recoveredIntervals []intervalView) {
	t.Helper()
	if live.Status != recovered.Status || live.CPUUsageNanos != recovered.CPUUsageNanos ||
		live.Coverage != recovered.Coverage || live.Covered != recovered.Covered ||
		live.Expected != recovered.Expected || live.MaxUncertainty != recovered.MaxUncertainty ||
		live.CrossNodeUncertainty != recovered.CrossNodeUncertainty ||
		len(live.Members) != len(recovered.Members) {
		t.Fatalf("replay diverged:\nlive      %#v\nrecovered %#v", live, recovered)
	}
	for i := range live.Members {
		if live.Members[i].Instance != recovered.Members[i].Instance ||
			live.Members[i].CPUUsageNanos != recovered.Members[i].CPUUsageNanos ||
			live.Members[i].Uncertainty != recovered.Members[i].Uncertainty {
			t.Fatalf("member %d diverged:\nlive      %#v\nrecovered %#v", i, live.Members[i], recovered.Members[i])
		}
	}
	if len(liveIntervals) != len(recoveredIntervals) {
		t.Fatalf("intervals %d vs %d", len(liveIntervals), len(recoveredIntervals))
	}
	for i := range liveIntervals {
		if liveIntervals[i] != recoveredIntervals[i] {
			t.Fatalf("interval %d diverged:\nlive      %#v\nrecovered %#v", i, liveIntervals[i], recoveredIntervals[i])
		}
	}
}

type intervalView struct {
	ID           string
	CPUDelta     uint64
	Wall         int64
	Uncertainty  time.Duration
	MixedCaliber bool
	Reliability  string
}

func snapshotIntervals(svc *Service) []intervalView {
	snapshot := svc.Aggregate.Snapshot()
	views := make([]intervalView, 0, len(snapshot.Intervals))
	for _, interval := range snapshot.Intervals {
		views = append(views, intervalView{
			ID: interval.ID, CPUDelta: interval.CPUDeltaNanos, Wall: interval.WallNanos,
			Uncertainty: interval.Uncertainty, MixedCaliber: interval.MixedCaliber, Reliability: string(interval.Reliability),
		})
	}
	return views
}

// During the upgrade window v1 and v2 frames interleave in one log. Replaying
// that log from a checkpoint must reproduce the live adjudication exactly,
// and replaying it twice must reproduce it again.
func TestMixedCaliberReplayIsStable(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	svc := openAt(t, dir)
	registerNodeA(t, svc, base)
	if _, err := svc.Ingest(batch(base, "b1", 1, 0, uint64(time.Second), uint64(2*time.Second))); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Upgrade window: the old agent keeps delivering while the new one starts.
	if _, err := svc.IngestV1(legacyBatchFor("node-a", 55, base, "legacy-b2", 4, 3000000, 4000000, 5000000)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Ingest(batch(base, "b3", 7, uint64(6*time.Second), uint64(7*time.Second), uint64(8*time.Second))); err != nil {
		t.Fatal(err)
	}
	query := aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(8 * time.Second), MinCoverage: 1}
	live, err := svc.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	if live.Status != aggregate.StatusComplete || live.CPUUsageNanos != uint64(8*time.Second) {
		t.Fatalf("live query %#v", live)
	}
	liveIntervals := snapshotIntervals(svc)
	var mixed int
	for _, view := range liveIntervals {
		if view.MixedCaliber {
			mixed++
		}
	}
	if mixed != 2 {
		t.Fatalf("expected exactly the two straddling intervals to be mixed, got %d of %#v", mixed, liveIntervals)
	}
	if want := []byte{2, 2, 2, 2, 2, 2, 1, 1, 1, 2, 2, 2}; !equalVersions(frameVersions(t, svc), want) {
		t.Fatalf("frame versions %v, want %v", frameVersions(t, svc), want)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := openAt(t, dir)
	recovered, err := reopened.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	compareStability(t, live, recovered, liveIntervals, snapshotIntervals(reopened))
	checkpoint, _, err := reopened.History.Load()
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.ClockVersion != 1 {
		t.Fatalf("checkpoint clock version %d", checkpoint.ClockVersion)
	}
	if len(checkpoint.Calibers) != 1 || checkpoint.Calibers[0].Format != sampler.ClockFormatV2Anchor {
		t.Fatalf("checkpoint at the v2 frontier must record the v2 caliber: %#v", checkpoint.Calibers)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	// A second replay of the same log and checkpoint lands on the same verdicts.
	again := openAt(t, dir)
	twice, err := again.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	compareStability(t, live, twice, liveIntervals, snapshotIntervals(again))
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
}

// After a rollback the fleet is back on old agents: v1 frames append behind
// v2 frames and behind a checkpoint, and recovery across that boundary still
// works.
func TestRollbackAppendsV1FramesAfterV2(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	svc := openAt(t, dir)
	registerNodeA(t, svc, base)
	if _, err := svc.Ingest(batch(base, "b1", 1, 0, uint64(time.Second), uint64(2*time.Second))); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}

	svc = openAt(t, dir)
	if _, err := svc.IngestV1(legacyBatchFor("node-a", 55, base, "rb1", 4, 3000000, 4000000)); err != nil {
		t.Fatal(err)
	}
	if want := []byte{2, 2, 2, 2, 2, 2, 1, 1}; !equalVersions(frameVersions(t, svc), want) {
		t.Fatalf("frame versions %v, want %v", frameVersions(t, svc), want)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}

	svc = openAt(t, dir)
	defer svc.Close()
	result, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(4 * time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != aggregate.StatusComplete || result.CPUUsageNanos != uint64(4*time.Second) {
		t.Fatalf("recovery across the rollback boundary: %#v", result)
	}
}

// The checkpoint persists the adjudicated version of both clock calibers, and
// the service enforces the cross-node error bound on aggregation.
func TestCheckpointRecordsBothCaliberAdjudications(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	svc := openAt(t, dir)
	registerNodeA(t, svc, base)
	if err := svc.AddClock(sampler.ClockAnchor{Node: "node-b", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RegisterInstance(identity.Instance{
		Key: identity.InstanceKey{Node: "node-b", CgroupID: 56, Generation: 1}, Name: "app", StartedAt: base,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-b", PodName: "app-2", ControllerUID: "ctl-a", ControllerName: "deploy", ContainerName: "app"},
	}); err != nil {
		t.Fatal(err)
	}
	// node-a runs the new agent, node-b is still on the old one.
	if _, err := svc.Ingest(batch(base, "a1", 1, 0, uint64(time.Second), uint64(2*time.Second))); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.IngestV1(legacyBatchFor("node-b", 56, base, "b1", 1, 0, 1000000, 2000000)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpoint, _, err := svc.History.Load()
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.ClockVersion != 2 {
		t.Fatalf("clock version %d, want 2", checkpoint.ClockVersion)
	}
	calibers := map[sampler.ClockFormat]int{}
	for _, state := range checkpoint.Calibers {
		calibers[state.Format] = state.Frontiers
	}
	if calibers[sampler.ClockFormatV2Anchor] != 1 || calibers[sampler.ClockFormatV1Millis] != 1 {
		t.Fatalf("checkpoint must adjudicate both calibers: %#v", checkpoint.Calibers)
	}

	query := aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(2 * time.Second), MinCoverage: 1}
	result, err := svc.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != aggregate.StatusComplete {
		t.Fatalf("7.5ms combined uncertainty fits the 250ms policy bound: %#v", result)
	}
	// node-a v2 intervals carry up to 2.75ms, node-b v1 intervals up to
	// 4.75ms (anchor + drift + the 1ms quantization floor per endpoint).
	if result.CrossNodeUncertainty != 7500*time.Microsecond {
		t.Fatalf("cross-node uncertainty %s", result.CrossNodeUncertainty)
	}
	query.MaxUncertainty = 5 * time.Millisecond
	gated, err := svc.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	if gated.Status != aggregate.StatusUncertain {
		t.Fatalf("5ms bound must refuse the 7ms cross-node sum: %#v", gated)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
}

// The replay plan decodes v1 frames by their version marker and quarantines
// versions it does not know, instead of guessing from payload values.
func TestPlanReplayClassifiesMixedFrames(t *testing.T) {
	dir := t.TempDir()
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	svc := openAt(t, dir)
	defer svc.Close()
	registerNodeA(t, svc, base)
	if _, err := svc.Ingest(batch(base, "b1", 1, 0, uint64(time.Second))); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.IngestV1(legacyBatchFor("node-a", 55, base, "legacy-b2", 3, 2000000)); err != nil {
		t.Fatal(err)
	}
	frames, err := svc.InspectLog()
	if err != nil {
		t.Fatal(err)
	}
	frames = append(frames, sampler.Frame{Version: 9, Type: sampler.FrameSample, Sequence: uint64(len(frames)) + 1})
	plan := PlanReplay(frames, 0, svc.Registry)
	if err := plan.Validate(); err != nil {
		t.Fatal(err)
	}
	var legacySubject, unknownVersion bool
	for _, action := range plan.Actions {
		if action.Type == sampler.FrameSample && action.Sequence == 5 {
			if action.State != "apply" || action.Subject != "node-a/legacy/3" {
				t.Fatalf("v1 frame action %#v", action)
			}
			legacySubject = true
		}
		if action.Sequence == uint64(len(frames)) {
			if action.State != "quarantine" {
				t.Fatalf("unknown version must be quarantined: %#v", action)
			}
			unknownVersion = true
		}
	}
	if !legacySubject || !unknownVersion {
		t.Fatalf("plan missing expected actions: %#v", plan.Actions)
	}
}
