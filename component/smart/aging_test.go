package smart

import (
	"math"
	"testing"
	"time"
)

func setTTFBAt(rt *RouteTable, key, domain, proxy string, at int64) {
	rt.mu.Lock()
	rt.rows[key].domain(domain).proxies[proxy].TTFBAt = at
	rt.mu.Unlock()
}

func cellOf(rt *RouteTable, key, domain, proxy string) proxyCell {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	return *rt.rows[key].domain(domain).proxies[proxy]
}

// A current estimate keeps the usual 4:1 weighting.
func TestTTFBCurrentEstimateKeepsNormalGain(t *testing.T) {
	rt := NewRouteTable(10)
	rt.UpdateTTFB("k", "d", "p", 1000)
	rt.UpdateTTFB("k", "d", "p", 100)
	if got := cellOf(rt, "k", "d", "p").TTFB; got != 820 {
		t.Fatalf("TTFB = %d, want 820", got)
	}
}

// After an hour without samples, a new sample nearly replaces the estimate,
// and the drift from the old baseline is not booked as jitter.
func TestTTFBOldEstimateYieldsToNewSample(t *testing.T) {
	rt := NewRouteTable(10)
	rt.UpdateTTFB("k", "d", "p", 2000)
	rt.UpdateTTFB("k", "d", "p", 2000)
	jitterBefore := cellOf(rt, "k", "d", "p").Jitter
	setTTFBAt(rt, "k", "d", "p", time.Now().Add(-time.Hour).Unix())
	rt.UpdateTTFB("k", "d", "p", 100)
	c := cellOf(rt, "k", "d", "p")
	want := 100 + 1900*0.8*math.Exp(-6)
	if math.Abs(float64(c.TTFB)-want) > 1 {
		t.Fatalf("TTFB = %d, want about %.0f", c.TTFB, want)
	}
	if c.Jitter-jitterBefore > 10 {
		t.Fatalf("stale drift booked as jitter: %.1f -> %.1f", jitterBefore, c.Jitter)
	}
	if age, ok := rt.ProxyTTFBAge("k", "d", "p", time.Now()); !ok || age > time.Second {
		t.Fatalf("sample time not refreshed: %v %v", age, ok)
	}
}

// Restored data without a timestamp counts as old evidence.
func TestTTFBUnknownAgeIsOld(t *testing.T) {
	rt := NewRouteTable(10)
	rt.UpdateTTFB("k", "d", "p", 2000)
	setTTFBAt(rt, "k", "d", "p", 0)
	if age, ok := rt.ProxyTTFBAge("k", "d", "p", time.Now()); !ok || age < 24*time.Hour {
		t.Fatalf("unknown age reported as %v", age)
	}
	rt.UpdateTTFB("k", "d", "p", 100)
	if got := cellOf(rt, "k", "d", "p").TTFB; got != 100 {
		t.Fatalf("TTFB = %d, want 100", got)
	}
}
