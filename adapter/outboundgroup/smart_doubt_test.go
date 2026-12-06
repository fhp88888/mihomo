package outboundgroup

import (
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"testing"
	"time"
)

func TestDoubtSchedulesEarlyTrialAndDoesNotDuplicate(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	key, domain := "k", "d"
	now := time.Now()
	s.routeTable.SetBestProxyAndTCPProbed(key, domain, "a")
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

func TestDoubtGroupBudgetAcrossTargets(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	now := time.Now()
	ps := []C.Proxy{&stubProxy{name: "a", delay: 20}, &stubProxy{name: "b", delay: 25}}
	for _, domain := range []string{"one", "two", "three", "four", "five"} {
		s.routeTable.SetBestProxyAndTCPProbed("k", domain, "a")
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

// A performance doubt excludes the node for a fixed period under its own code.
// A reachability answer proves nothing about TTFB, so it must not lift it.
func TestDoubtExclusionIsFixedAndSkipsFeedback(t *testing.T) {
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
	if nodes["p"] != smart.HostStatusDoubt {
		t.Fatalf("doubt wrote code %d, want %d", nodes["p"], smart.HostStatusDoubt)
	}
	before, _ := s.routeTable.ProxyTTFBPrior(key, domain, "p")
	serve(3000)
	after, _ := s.routeTable.ProxyTTFBPrior(key, domain, "p")
	if before != after {
		t.Fatal("excluded connection changed history")
	}
	if got := s.responseCandidates(m, []C.Proxy{p, q}, true); len(got) != 1 || got[0].Name() != "q" {
		t.Fatal("existing filter did not exclude node")
	}
	recovery := m.Clone()
	s.applyNodeAnswer(recovery, p, smart.Verdict{Action: smart.VerdictReachable})
	if !s.nodeBlocked(domain, "p") {
		t.Fatal("reachability answer lifted a performance exclusion")
	}
}
