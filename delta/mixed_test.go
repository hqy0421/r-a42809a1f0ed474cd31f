package delta

import (
	"strings"
	"testing"
	"time"

	"metricferry/identity"
	"metricferry/sampler"
)

func caliberSample(key identity.InstanceKey, sequence, cpu uint64, at time.Time, uncertainty time.Duration, format sampler.ClockFormat) sampler.Sample {
	s := sample(key, sequence, cpu, at)
	s.Uncertainty = uncertainty
	s.ClockFormat = format
	s.Raw.ClockFormat = format
	return s
}

// A mixed-caliber interval is aggregated when the error upper bound permits,
// and only then: the same endpoints one quantization floor later must be
// refused as clock_uncertain.
func TestMixedCaliberIntervalRespectsUncertaintyBound(t *testing.T) {
	engine := NewEngine(DefaultPolicy())
	key := identity.InstanceKey{Node: "n", CgroupID: 9, Generation: 1}
	base := time.Now().UTC().Truncate(time.Second)

	engine.Apply(caliberSample(key, 1, 0, base, 1250*time.Microsecond, sampler.ClockFormatV2Anchor))
	mixed := engine.Apply(caliberSample(key, 2, uint64(time.Second), base.Add(time.Second), 2250*time.Microsecond, sampler.ClockFormatV1Millis))
	if !mixed.Accepted || mixed.Interval == nil {
		t.Fatalf("mixed interval within bound must be accepted: %#v", mixed)
	}
	if !mixed.Interval.MixedCaliber {
		t.Fatal("interval across calibers must be marked mixed")
	}
	if mixed.Interval.Uncertainty != 3500*time.Microsecond {
		t.Fatalf("uncertainty %s", mixed.Interval.Uncertainty)
	}

	// Same calibers on both sides: not mixed.
	same := engine.Apply(caliberSample(key, 3, uint64(2*time.Second), base.Add(2*time.Second), 2250*time.Microsecond, sampler.ClockFormatV1Millis))
	if !same.Accepted || same.Interval.MixedCaliber {
		t.Fatalf("same-caliber interval must not be marked mixed: %#v", same)
	}
}

func TestMixedCaliberIntervalRefusedWhenBoundExceeded(t *testing.T) {
	engine := NewEngine(DefaultPolicy())
	key := identity.InstanceKey{Node: "n", CgroupID: 10, Generation: 1}
	base := time.Now().UTC().Truncate(time.Second)

	engine.Apply(caliberSample(key, 1, 0, base, 1250*time.Microsecond, sampler.ClockFormatV2Anchor))
	// Endpoints 1.5ms apart: combined uncertainty 3.5ms consumes the interval
	// twice over, so aggregation is refused even though 3.5ms is far below
	// the 250ms policy ceiling.
	tight := engine.Apply(caliberSample(key, 2, 1000, base.Add(1500*time.Microsecond), 2250*time.Microsecond, sampler.ClockFormatV1Millis))
	if tight.Accepted || tight.Reason != ClockUncertain {
		t.Fatalf("interval inside the uncertainty bound must be refused: %#v", tight)
	}
	if !strings.Contains(tight.Detail, "mixed clock calibers") {
		t.Fatalf("detail should name the mixed calibers: %q", tight.Detail)
	}
	if !tight.Advanced {
		t.Fatal("frontier must still advance past an uncertain endpoint")
	}
}
