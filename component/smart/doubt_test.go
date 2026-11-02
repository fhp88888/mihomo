package smart

import (
	"math"
	"testing"
	"time"
)

func TestDoubtThresholdBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		reference, deviation, value float64
		download, abnormal          bool
	}{
		{"ttfb minimum equal", 100, 0, 150, false, false},
		{"ttfb minimum exceeded", 100, 0, 151, false, true},
		{"ttfb ratio equal", 500, 0, 600, false, false},
		{"ttfb ratio exceeded", 500, 0, 601, false, true},
		{"ttfb deviation equal", 100, 40, 180, false, false},
		{"ttfb deviation exceeded", 100, 40, 181, false, true},
		{"download ratio equal", 1000, 0, 600, true, false},
		{"download ratio exceeded", 1000, 0, 599, true, true},
		{"download deviation equal", 1000, 250, 500, true, false},
		{"download deviation exceeded", 1000, 250, 499, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := qualityDoubt{reference: tc.reference, deviation: tc.deviation, samples: 3}
			q.observe(tc.value, 1, tc.download, time.Now())
			if (q.bad == 1) != tc.abnormal {
				t.Fatalf("bad votes=%d, want abnormal=%t", q.bad, tc.abnormal)
			}
		})
	}
}

func TestDoubtIndependentEvidenceRecoveryAndExpiry(t *testing.T) {
	now := time.Now()
	q := qualityDoubt{}
	for i := uint64(1); i <= 3; i++ {
		q.observe(100, i, false, now)
	}
	if q.observe(900, 4, false, now) || q.observe(900, 4, false, now) {
		t.Fatal("one flow raised TTFB doubt")
	}
	if !q.observe(900, 5, false, now) {
		t.Fatal("independent bad TTFBs did not raise doubt")
	}
	if q.reference != 100 {
		t.Fatal("bad feedback contaminated healthy reference")
	}
	q.observe(100, 6, false, now)
	q.observe(100, 6, false, now)
	if !q.active {
		t.Fatal("one recovery flow cleared doubt")
	}
	q.observe(100, 7, false, now)
	if q.active {
		t.Fatal("independent recovery did not clear doubt")
	}
	q.observe(900, 8, false, now)
	q.observe(900, 9, false, now)
	q.observe(900, 10, false, now.Add(doubtEvidenceAge+time.Second))
	if q.active || q.samples != 1 {
		t.Fatal("old baseline did not expire")
	}
}

func TestDownloadDoubtRequiresIndependentFlowsAndIgnoresInvalid(t *testing.T) {
	q := qualityDoubt{}
	now := time.Now()
	for i := uint64(1); i <= 3; i++ {
		q.observe(1000000, i, true, now)
	}
	for i := 0; i < 100; i++ {
		if q.observe(10000, 4, true, now) {
			t.Fatal("one long flow raised doubt")
		}
	}
	if q.observe(10000, 5, true, now) {
		t.Fatal("two completed transfers raised doubt")
	}
	if !q.observe(10000, 6, true, now) {
		t.Fatal("three slow completed transfers did not raise doubt")
	}
	ref := q.reference
	for _, v := range []float64{0, -1, math.NaN(), math.Inf(1)} {
		q.observe(v, 6, true, now)
	}
	if q.reference != ref || !q.active {
		t.Fatal("invalid speed changed doubt")
	}
}

func TestDoubtLeaseGenerationAndTargetIsolation(t *testing.T) {
	rt := NewRouteTable(10)
	now := time.Now()
	key, domain := "k", "d"
	rt.SetBestProxy(key, domain, "a")
	for i := uint64(1); i <= 3; i++ {
		rt.ObserveDoubt(key, domain, "a", 100, i, false, now)
	}
	rt.ObserveDoubt(key, domain, "a", 900, 4, false, now)
	rt.ObserveDoubt(key, domain, "a", 900, 5, false, now)
	d := rt.CurrentDoubt(key, domain, now)
	if !d.TTFB || rt.CurrentDoubt(key, "other", now).Active() {
		t.Fatal("doubt scope incorrect")
	}
	trial := rt.ClaimDoubtTrial(key, domain, "a", now)
	if trial == 0 || rt.ClaimDoubtTrial(key, domain, "a", now) != 0 {
		t.Fatal("concurrent lease accepted")
	}
	rt.FinishDoubtTrial(key, domain, d.Generation, trial)
	if rt.ClaimDoubtTrial(key, domain, "a", now.Add(time.Second)) != 0 {
		t.Fatal("cooldown bypassed")
	}
	newer := rt.ClaimDoubtTrial(key, domain, "a", now.Add(6*time.Second))
	rt.FinishDoubtTrial(key, domain, d.Generation, trial)
	if newer == 0 || rt.ClaimDoubtTrial(key, domain, "a", now.Add(12*time.Second)) != 0 {
		t.Fatal("old release cleared newer lease")
	}
	rt.SetBestProxy(key, domain, "b")
	rt.SetBestProxy(key, domain, "a")
	if rt.PromoteDoubtBest(key, domain, "a", "c", d.Generation, false) {
		t.Fatal("ABA feedback promoted old result")
	}
}

func TestDownloadBadTransferInterruptsRecovery(t *testing.T) {
	q := qualityDoubt{}
	now := time.Now()
	for i := uint64(1); i <= 3; i++ {
		q.observe(1000000, i, true, now)
	}
	for i := uint64(4); i <= 6; i++ {
		q.observe(10000, i, true, now)
	}
	q.observe(1000000, 7, true, now)
	q.observe(10000, 8, true, now)
	q.observe(1000000, 9, true, now)
	if !q.active {
		t.Fatal("bad transfer failed to interrupt recovery")
	}
	q.observe(1000000, 10, true, now)
	if q.active {
		t.Fatal("independent clean recovery failed")
	}
}

func TestDownloadPreferenceSurvivesFiveMinutesWithFreshDelivery(t *testing.T) {
	rt := NewRouteTable(10)
	now := time.Now()
	key, domain := "k", "d"
	rt.SetBestProxy(key, domain, "a")
	generation := rt.CurrentDoubt(key, domain, now).Generation
	rt.PromoteDoubtBest(key, domain, "a", "b", generation, true)
	later := now.Add(6 * time.Minute)
	for i := uint64(1); i <= 3; i++ {
		rt.ObserveDoubt(key, domain, "b", 400000, i, true, later)
	}
	if rt.DownloadBestToRetain(key, domain, later) != "b" || !rt.CurrentDoubt(key, domain, later).DownloadValidated {
		t.Fatal("fixed timer undid a fresh transfer comparison")
	}
	if rt.DownloadBestToRetain(key, domain, later.Add(doubtEvidenceAge+time.Second)) != "" {
		t.Fatal("idle transfer preference never expired")
	}
}
