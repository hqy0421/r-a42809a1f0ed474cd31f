package aggregate

import (
	"testing"
	"time"

	"metricferry/delta"
	"metricferry/identity"
)

func nodeInterval(id, node string, cgroup uint64, base time.Time, uncertainty time.Duration) delta.Interval {
	return delta.Interval{
		ID: id, Instance: identity.InstanceKey{Node: node, CgroupID: cgroup, Generation: 1},
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-" + node, ControllerUID: "ctl", ContainerName: "app"},
		Start:    base, End: base.Add(time.Minute), StartSequence: 1, EndSequence: 2,
		CPUDeltaNanos: uint64((30 * time.Second).Nanoseconds()), WallNanos: time.Minute.Nanoseconds(), CPUCores: 0.5,
		MemoryEndBytes: 100, MemoryPeakBytes: 100, Reliability: delta.Reliable, Uncertainty: uncertainty,
	}
}

func setupTwoNodes(t *testing.T) (*Engine, time.Time) {
	t.Helper()
	registry := identity.NewRegistry()
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	for _, node := range []string{"node-a", "node-b"} {
		cgroup := uint64(1)
		if node == "node-b" {
			cgroup = 2
		}
		_, _, err := registry.Register(identity.Instance{
			Key: identity.InstanceKey{Node: node, CgroupID: cgroup, Generation: 1}, Name: "app", StartedAt: base,
			Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-" + node, ControllerUID: "ctl", ContainerName: "app"},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return NewEngine(registry), base
}

// Cross-node aggregation sums independent clock domains: the result is only
// promoted while the combined error upper bound permits.
func TestCrossNodeAggregationRespectsUncertaintyBound(t *testing.T) {
	engine, base := setupTwoNodes(t)
	if _, err := engine.Add(nodeInterval("a1", "node-a", 1, base, 120*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Add(nodeInterval("b1", "node-b", 2, base, 150*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	query := Query{Kind: QueryController, UID: "ctl", Start: base, End: base.Add(time.Minute), MinCoverage: 1}

	ungated, err := engine.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	if ungated.Status != StatusComplete {
		t.Fatalf("without a bound the aggregate is complete: %#v", ungated)
	}
	if ungated.CrossNodeUncertainty != 270*time.Millisecond {
		t.Fatalf("cross-node uncertainty %s", ungated.CrossNodeUncertainty)
	}

	query.MaxUncertainty = 300 * time.Millisecond
	within, err := engine.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	if within.Status != StatusComplete {
		t.Fatalf("bound 300ms permits the 270ms sum: %#v", within)
	}

	query.MaxUncertainty = 250 * time.Millisecond
	beyond, err := engine.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	if beyond.Status != StatusUncertain {
		t.Fatalf("bound 250ms must refuse the 270ms sum: %#v", beyond)
	}
	if beyond.CPUUsageNanos != uint64((60 * time.Second).Nanoseconds()) {
		t.Fatalf("evidence numbers stay visible: %d", beyond.CPUUsageNanos)
	}
}

// A single-node aggregate shares one clock domain; the cross-node gate does
// not apply to it.
func TestSingleNodeAggregateIgnoresCrossNodeBound(t *testing.T) {
	engine, base := setupTwoNodes(t)
	if _, err := engine.Add(nodeInterval("a1", "node-a", 1, base, 120*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	result, err := engine.Query(Query{
		Kind: QueryPod, UID: "pod-node-a", Start: base, End: base.Add(time.Minute),
		MinCoverage: 1, MaxUncertainty: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusComplete || result.CrossNodeUncertainty != 0 {
		t.Fatalf("single-node result must not be gated: %#v", result)
	}
}
