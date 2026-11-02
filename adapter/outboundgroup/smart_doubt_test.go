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

func TestDoubtCandidateCooldownPreservesBestTTFBBound(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	s.routeTable.UpdateTTFB("k", "d", "a", 60)
	st := &businessExplorationState{tried: map[string]bool{}, inflight: map[string]int{}, doubtTried: map[string]time.Time{"b": time.Now()}}
	ps := []C.Proxy{&stubProxy{name: "a", delay: 20}, &stubProxy{name: "b", delay: 25}, &stubProxy{name: "c", delay: 35}, &stubProxy{name: "expensive", delay: 60}}
	if p := s.selectBusinessDoubtChallenger(st, "k", "d", "a", ps); p == nil || p.Name() != "c" {
		t.Fatal("cooling candidate retried or next candidate lost")
	}
	st.doubtTried["c"] = time.Now()
	if p := s.selectBusinessDoubtChallenger(st, "k", "d", "a", ps); p != nil {
		t.Fatal("cooldown bypassed the strict Best TTFB bound")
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

func TestDoubtUsesExistingHostTimerAndSkipsFeedback(t *testing.T) {
	p, q := newResponseProxy("p", 200), newResponseProxy("q", 200)
	s := newResponseSmart(t, p, q)
	s.sampleRate = 1
	m := &C.Metadata{Host: "doubt.example.com"}
	key, domain := routeKey(m), routeDomain(m)
	serve := func(ttfb int64) {
		conn := s.wrapTCPConn(&firstReadResultConn{results: []firstReadResult{{n: 1}}}, p, m, ttfb)
		if _, err := conn.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, ttfb := range []int64{100, 100, 100, 900, 900} {
		serve(ttfb)
	}
	nodes, _ := s.store.GetHostStatus(s.Name(), s.configName, domain, s.maxFailedTimes)
	if nodes["p"] != blockCodeAnswer {
		t.Fatal("doubt did not use the existing host timer")
	}
	before, _ := s.routeTable.ProxyTTFBPrior(key, domain, "p")
	serve(3000)
	after, _ := s.routeTable.ProxyTTFBPrior(key, domain, "p")
	if before != after {
		t.Fatal("excluded connection changed history")
	}
	if got := s.responseCandidates(m, []C.Proxy{p, q}); len(got) != 1 || got[0].Name() != "q" {
		t.Fatal("existing filter did not exclude node")
	}
	recovery := m.Clone()
	recovery.WildcardTarget, recovery.SmartTarget = domain, domain
	s.applyNodeAnswer(recovery, "p", smart.Verdict{Action: smart.VerdictReachable})
	serve(90)
	after, _ = s.routeTable.ProxyTTFBPrior(key, domain, "p")
	if s.nodeBlocked(domain, "p") || after.Mean >= before.Mean {
		t.Fatal("shared recovery did not resume learning")
	}
}
