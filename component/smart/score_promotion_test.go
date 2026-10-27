package smart

import "testing"

func TestConnectionScorePromotion(t *testing.T) {
	for _, tc := range []struct {
		name     string
		raw      int64
		speed    float64
		hasSpeed bool
		want     bool
	}{
		{"raw beats poor EMA", 100, 0, false, true},
		{"raw loses despite good speed history", 300, 0, false, false},
		{"equal retains incumbent", 200, 0, false, false},
		{"less than five percent retains incumbent", 191, 0, false, false},
		{"exactly five percent retains incumbent", 190, 0, false, false},
		{"over five percent promotes without 35ms gain", 189, 0, false, true},
		{"raw throughput outweighs slower first byte", 300, 10 * 1024 * 1024, true, true},
		{"failed first read cannot promote", 0, 10 * 1024 * 1024, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := NewRouteTable(10)
			rt.UpdateTTFB("k", "d", "a", 200)
			rt.UpdateTTFB("k", "d", "b", 1000)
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
