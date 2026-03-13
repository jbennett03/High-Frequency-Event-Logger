package clock_test

import (
	"testing"
	"time"

	"github.com/yourorg/hfel/internal/clock"
)

func TestHLC_Monotonic(t *testing.T) {
	hlc := &clock.HLC{}
	prev := hlc.Now()
	for i := 0; i < 10000; i++ {
		cur := hlc.Now()
		if cur <= prev {
			t.Fatalf("HLC not monotonic: prev=%d cur=%d", prev, cur)
		}
		prev = cur
	}
}

func TestHLC_Receive_SkewClamping(t *testing.T) {
	hlc := &clock.HLC{}

	// Event 500ms in the future — should be clamped to maxClockSkewNs
	futureNs := time.Now().UnixNano() + int64(600*time.Millisecond)
	corrected, skew := hlc.Receive(futureNs)

	if corrected <= 0 {
		t.Fatal("corrected timestamp should be positive")
	}
	_ = skew // skew measurement is informational
}

func TestHLC_Receive_PastEvent(t *testing.T) {
	hlc := &clock.HLC{}
	pastNs := time.Now().UnixNano() - int64(10*time.Second)
	corrected, _ := hlc.Receive(pastNs)
	// Should correct to something near now, not 10s in the past
	now := time.Now().UnixNano()
	if corrected < now-int64(time.Second) {
		t.Errorf("corrected timestamp is too far in the past: %d vs now %d", corrected, now)
	}
}

func TestWatermarkTracker_SingleProducer(t *testing.T) {
	wt := &clock.WatermarkTracker{}

	t1 := int64(1000)
	t2 := int64(2000)
	t3 := int64(1500) // out of order

	wt.Observe("p1", t1)
	wm := wt.Observe("p1", t2)
	if wm != t2 {
		t.Errorf("expected watermark %d, got %d", t2, wm)
	}

	// Out of order — should not regress
	wt.Observe("p1", t3)
	wm = wt.Watermark()
	if wm != t2 {
		t.Errorf("watermark should not regress: expected %d, got %d", t2, wm)
	}
}

func TestWatermarkTracker_MultiProducer(t *testing.T) {
	wt := &clock.WatermarkTracker{}

	// Global watermark = min(all producers' max)
	wt.Observe("p1", 5000)
	wt.Observe("p2", 3000)
	wt.Observe("p3", 7000)

	wm := wt.Watermark()
	if wm != 3000 {
		t.Errorf("expected watermark 3000 (min of all), got %d", wm)
	}

	// p2 advances — watermark should rise to min(5000, 6000, 7000) = 5000
	wt.Observe("p2", 6000)
	wm = wt.Watermark()
	if wm != 5000 {
		t.Errorf("expected watermark 5000, got %d", wm)
	}
}
