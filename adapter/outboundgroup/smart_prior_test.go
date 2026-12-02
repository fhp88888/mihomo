package outboundgroup

import (
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func TestPriorReordersExplorationWithRecentEvidence(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	const key, domain, best = "example.com", "www.example.com", "best"
	s.routeTable.UpdateTTFB(key, domain, best, 400)
	s.routeTable.UpdateTTFB(key, "cdn.example.com", best, 3000)
	s.routeTable.UpdateTTFB(key, "cdn.example.com", "promising", 180)
	now := time.Now()
	s.routeTable.SetBestProxyAndTCPProbed(key, domain, best)
	ps := []C.Proxy{
		&stubProxy{name: best, delay: 15},
		&stubProxy{name: "cheap", delay: 20},
		&stubProxy{name: "promising", delay: 35},
	}
	st := &businessExplorationState{calls: 2}
	if got := s.selectBusinessChallenger(st, key, domain, best, ps, true).Name(); got != "promising" {
		t.Fatalf("exploration chose %q, want promising", got)
	}
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
		want    string
	}{
		{"inside two hours", 119 * time.Minute, "promising"},
		{"outside two hours", 121 * time.Minute, "cheap"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := s.orderByPrior(st, key, domain, best, ps[1:], now.Add(tc.elapsed)).Name(); got != tc.want {
				t.Fatalf("chosen proxy = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPriorKeepsURLFallbackWithoutConservativeGain(t *testing.T) {
	const key, domain, best = "example.com", "www.example.com", "best"
	for _, tc := range []struct {
		name     string
		bestTTFB int64
		cdnTTFB  int64
		apiTTFB  int64
	}{
		{"no current best sample", 0, 180, 180},
		{"insufficient improvement", 400, 250, 250},
		{"high variance", 400, 20, 320},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := businessExplorationTestSmart()
			defer s.raceCoordinator.Close()
			s.routeTable.UpdateTTFB(key, "cdn.example.com", best, 400)
			if tc.bestTTFB > 0 {
				s.routeTable.UpdateTTFB(key, domain, best, tc.bestTTFB)
			}
			s.routeTable.UpdateTTFB(key, "cdn.example.com", "promising", tc.cdnTTFB)
			s.routeTable.UpdateTTFB(key, "api.example.com", "promising", tc.apiTTFB)
			ps := []C.Proxy{&stubProxy{name: "cheap"}, &stubProxy{name: "promising"}}
			if got := s.orderByPrior(&businessExplorationState{}, key, domain, best, ps, time.Now()).Name(); got != "cheap" {
				t.Fatalf("chosen proxy = %q, want URL-test fallback", got)
			}
		})
	}
}
