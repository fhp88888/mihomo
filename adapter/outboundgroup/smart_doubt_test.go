package outboundgroup

import (
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"testing"
	"time"
)

func TestDoubtDownloadPromotionRequiresTransferAndBoundsTTFB(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	key, domain := "k", "d"
	s.routeTable.SetBestProxy(key, domain, "a")
	generation := s.routeTable.CurrentDoubt(key, domain, time.Now()).Generation
	d := smart.Doubt{Download: true, RecentTTFB: 100, RecentSpeed: 100000, Generation: generation}
	s.evaluateDoubtTTFB(key, domain, "a", "b", 10, d)
	s.evaluateDoubtDownload(key, domain, "a", "b", 500, 1000000, d)
	s.evaluateDoubtDownload(key, domain, "a", "b", 100, 110000, d)
	if best, _ := s.routeTable.GetBestProxy(key, domain); best != "a" {
		t.Fatal("bad transfer evidence promoted")
	}
	s.evaluateDoubtDownload(key, domain, "a", "b", 120, 300000, d)
	if best, _ := s.routeTable.GetBestProxy(key, domain); best != "b" {
		t.Fatal("download gain could not promote")
	}
	s.evaluateDoubtDownload(key, domain, "a", "c", 100, 900000, d)
	if best, _ := s.routeTable.GetBestProxy(key, domain); best != "b" {
		t.Fatal("late result overwrote best")
	}
}

func TestDoubtSchedulesEarlyTrialAndDoesNotDuplicate(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	key, domain := "k", "d"
	now := time.Now()
	s.routeTable.SetBestProxy(key, domain, "a")
	for i := uint64(1); i <= 3; i++ {
		s.routeTable.ObserveDoubt(key, domain, "a", 100, i, false, now)
	}
	s.routeTable.ObserveDoubt(key, domain, "a", 900, 4, false, now)
	s.routeTable.ObserveDoubt(key, domain, "a", 900, 5, false, now)
	s.routeTable.UpdateTTFB(key, domain, "a", 900)
	s.routeTable.UpdateTTFB(key, domain, "b", 100)
	ps := []C.Proxy{&stubProxy{name: "a", delay: 20}, &stubProxy{name: "b", delay: 25}}
	d := s.planBusinessExploration(key, domain, ps)
	if d.phase != "doubt" || d.challenger == nil || d.challenger.Name() != "b" {
		t.Fatal("doubt waited for normal cadence")
	}
	next := s.planBusinessExploration(key, domain, ps)
	if next.phase == "doubt" {
		t.Fatal("duplicate doubt trial")
	}
}

func TestDemandWindowCapturesSlowTransferAndExcludesConsumerIdle(t *testing.T) {
	now := time.Now()
	w := smartDemandWindow{}
	w.observe(8192, now, now)
	if v := w.observe(8192, now, now.Add(600*time.Millisecond)); v != 0 {
		t.Fatal("tiny window sampled")
	}
	if v := w.observe(8192, now.Add(600*time.Millisecond), now.Add(1200*time.Millisecond)); v < 13000 || v > 14000 {
		t.Fatalf("slow transfer lost: %f", v)
	}
	w = smartDemandWindow{}
	w.observe(65536, now, now)
	for i := 1; i < 10; i++ {
		start := now.Add(time.Duration(i) * time.Second)
		if w.observe(65536, start, start.Add(time.Millisecond)) > 0 {
			t.Fatal("consumer idle became slow transfer")
		}
	}
}

func TestDownloadValidatedBestSurvivesStaleScoreRanking(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	key, domain := "k", "d"
	s.routeTable.SetBestProxy(key, domain, "a")
	generation := s.routeTable.CurrentDoubt(key, domain, time.Now()).Generation
	s.routeTable.UpdateTTFB(key, domain, "a", 60)
	s.routeTable.UpdateSpeed(key, domain, "a", 100000)
	s.routeTable.UpdateTTFB(key, domain, "b", 100)
	s.routeTable.UpdateSpeed(key, domain, "b", 400000)
	if !s.routeTable.PromoteDoubtBest(key, domain, "a", "b", generation, true) {
		t.Fatal("fixture promotion failed")
	}
	ps := []C.Proxy{&stubProxy{name: "a", delay: 20}, &stubProxy{name: "b", delay: 25}}
	ranked := s.rankCandidates(key, domain, ps, nil)
	if len(ranked) != 2 || ranked[0].Name() != "b" {
		t.Fatal("legacy score undid download validation")
	}
	if s.routeTable.AllowTTFBPromotion(key, domain, "a", time.Now()) {
		t.Fatal("unknown transfer evidence undid validation")
	}
}

func TestDoubtGroupBudgetAcrossTargets(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	now := time.Now()
	ps := []C.Proxy{&stubProxy{name: "a", delay: 20}, &stubProxy{name: "b", delay: 25}}
	for _, domain := range []string{"one", "two", "three", "four", "five"} {
		s.routeTable.SetBestProxy("k", domain, "a")
		s.routeTable.UpdateTTFB("k", domain, "b", 100)
		for i := uint64(1); i <= 3; i++ {
			s.routeTable.ObserveDoubt("k", domain, "a", 100, i, false, now)
		}
		s.routeTable.ObserveDoubt("k", domain, "a", 900, 4, false, now)
		s.routeTable.ObserveDoubt("k", domain, "a", 900, 5, false, now)
		d := s.planBusinessExploration("k", domain, ps)
		if (d.phase == "doubt") != (domain != "five") {
			t.Fatal("group-wide trial budget exceeded or blocked early")
		}
	}
}

func TestDoubtCandidateCooldownPreservesGlobalCostTier(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	st := &businessExplorationState{tried: map[string]bool{}, inflight: map[string]int{}, doubtTried: map[string]time.Time{"b": time.Now()}}
	ps := []C.Proxy{&stubProxy{name: "a", delay: 20}, &stubProxy{name: "b", delay: 25}, &stubProxy{name: "c", delay: 35}, &stubProxy{name: "expensive", delay: 60}}
	if p := s.selectBusinessDoubtChallenger(st, "k", "d", "a", ps); p == nil || p.Name() != "c" {
		t.Fatal("cooling candidate retried or next candidate lost")
	}
	st.doubtTried["c"] = time.Now()
	if p := s.selectBusinessDoubtChallenger(st, "k", "d", "a", ps); p != nil {
		t.Fatal("cooldown enlarged the allowed cost tier")
	}
}

func TestDownloadValidatedRouteCanImproveWithoutNewDoubt(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	s.routeTable.SetBestProxy("k", "d", "b")
	generation := s.routeTable.CurrentDoubt("k", "d", time.Now()).Generation
	baseline := smart.Doubt{DownloadValidated: true, RecentTTFB: 100, RecentSpeed: 300000, Generation: generation}
	s.evaluateDoubtDownload("k", "d", "b", "a", 80, 500000, baseline)
	if best, _ := s.routeTable.GetBestProxy("k", "d"); best != "a" {
		t.Fatal("validated route prevented future transfer improvement")
	}
}
