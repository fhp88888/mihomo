package smart

import "testing"

func TestConnectionScorePromotion(t *testing.T) {
	for _, tc := range []struct {
		name           string
		history, raw   int64
		speed          float64
		hasSpeed, want bool
	}{
		{"fast raw cannot bypass poor history", 1000, 100, 0, false, false},
		{"historical gain promotes despite slower raw", 100, 300, 0, false, true},
		{"equal retains incumbent", 200, 100, 0, false, false},
		{"less than five percent retains incumbent", 191, 100, 0, false, false},
		{"exactly five percent retains incumbent", 190, 100, 0, false, false},
		{"over five percent promotes", 189, 300, 0, false, true},
		{"historical throughput outweighs slower first byte", 300, 300, 10 * 1024 * 1024, true, true},
		{"failed first read cannot promote", 100, 0, 10 * 1024 * 1024, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := NewRouteTable(10)
			rt.UpdateTTFB("k", "d", "a", 200)
			rt.UpdateTTFB("k", "d", "b", tc.history)
			rt.UpdateSpeed("k", "d", "a", 1024*1024)
			rt.UpdateSpeed("k", "d", "b", 100*1024*1024)
			rt.SetBestProxy("k", "d", "a")
			generation := rt.rows["k"].domainTable["d"].bestGeneration
			_, _, got := rt.PromoteConnectionScore("k", "d", "a", "b", generation, ConnectionScoreSample{TTFB: tc.raw, Speed: tc.speed, HasSpeed: tc.hasSpeed})
			if got != tc.want {
				t.Fatalf("promoted=%v want=%v", got, tc.want)
			}
		})
	}
}

func TestConnectionScoreRejectsStaleGeneration(t *testing.T) {
	rt := NewRouteTable(10)
	rt.UpdateTTFB("k", "d", "a", 200)
	rt.UpdateTTFB("k", "d", "b", 100)
	rt.SetBestProxy("k", "d", "a")
	generation := rt.rows["k"].domainTable["d"].bestGeneration
	rt.SetBestProxy("k", "d", "b")
	rt.SetBestProxy("k", "d", "a")
	_, _, got := rt.PromoteConnectionScore("k", "d", "a", "b", generation, ConnectionScoreSample{TTFB: 50})
	if got {
		t.Fatal("late ABA result promoted")
	}
}

func TestExplorationEMAAndHistoricalPromotion(t *testing.T) {
	rt := NewRouteTable(10)
	rt.UpdateTTFB("k", "d", "a", 200)
	rt.UpdateTTFB("k", "d", "b", 400)
	rt.UpdateSpeed("k", "d", "b", 900)
	rt.UpdatePkgLoss("k", "d", "b", .3)
	rt.SetBestProxy("k", "d", "a")
	generation := rt.rows["k"].domainTable["d"].bestGeneration
	rt.UpdateExplorationTTFB("k", "d", "b", 100)
	rt.UpdateExplorationSpeed("k", "d", "b", 300)
	rt.UpdateExplorationPkgLoss("k", "d", "b", 0)
	b := rt.rows["k"].domainTable["d"].proxies["b"]
	if b.TTFB != 300 || b.Speed != 700 || b.PkgLoss < .199999 || b.PkgLoss > .200001 {
		t.Fatalf("unexpected challenger EMA: %+v", b)
	}
	if _, _, promoted := rt.PromoteConnectionScore("k", "d", "a", "b", generation, ConnectionScoreSample{TTFB: 100}); promoted {
		t.Fatal("single fast raw sample bypassed historical comparison")
	}
	for i := 0; i < 20; i++ {
		rt.UpdateExplorationTTFB("k", "d", "b", 100)
	}
	if _, _, promoted := rt.PromoteConnectionScore("k", "d", "a", "b", generation, ConnectionScoreSample{TTFB: 100}); !promoted {
		t.Fatal("sustained improvement did not promote")
	}
}
func TestObservationEMAWeights(t *testing.T) {
	if got := applyObservationEMA(300, 0, true, false); got != 240 {
		t.Fatalf("normal=%v", got)
	}
	if got := applyObservationEMA(300, 0, true, true); got != 200 {
		t.Fatalf("exploration=%v", got)
	}
	if got := applyObservationEMA(300, 90, false, true); got != 90 {
		t.Fatalf("first=%v", got)
	}
}
