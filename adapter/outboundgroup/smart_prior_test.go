package outboundgroup

import (
	"fmt"
	"sync"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func seedPriorErrors(m *smartPriorModel, proxy string, err float64, now time.Time) {
	for i := 0; i < 6; i++ {
		m.record(fmt.Sprintf("host%d.example.com", i), proxy, 200, 200+err, now)
	}
}

func TestReliablePriorRetainsURLFallbackUntilValidated(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	now := time.Now()
	s.routeTable.UpdateTTFB("example.com", "www.example.com", "best", 400)
	s.routeTable.UpdateTTFB("example.com", "cdn.example.com", "promising", 180)
	s.routeTable.UpdateTTFB("example.com", "cdn.example.com", "best", 400)
	st := &businessExplorationState{calls: 2}
	ps := []C.Proxy{&stubProxy{name: "cheap", delay: 20}, &stubProxy{name: "promising", delay: 35}}
	choose := func(enabled bool, timestamp time.Time) string {
		return s.orderByReliablePrior(st, "example.com", "www.example.com", "best", ps, enabled, timestamp).Name()
	}
	if choose(true, now) != "cheap" {
		t.Fatal("unvalidated prior displaced URL fallback")
	}
	seedPriorErrors(&s.priorModel, "promising", 20, now)
	if choose(true, now) != "promising" {
		t.Fatal("validated advantage did not advance candidate")
	}
	if choose(false, now) != "cheap" {
		t.Fatal("control arm changed candidate order")
	}
	if choose(true, now.Add(priorEvidenceAge+time.Second)) != "cheap" {
		t.Fatal("expired evidence influenced choice")
	}
	seedPriorErrors(&s.priorModel, "promising", 300, now)
	if choose(true, now) != "cheap" {
		t.Fatal("large prediction errors were ignored")
	}
}

func TestPriorCalibrationCountsDomainsAndExcludesDestination(t *testing.T) {
	m := &smartPriorModel{}
	now := time.Now()
	for i := 0; i < 20; i++ {
		m.record("same.example.com", "p", 100, 110, now)
	}
	if _, n, ok := m.errorBudget("new.example.com", "p", now); ok || n != 1 {
		t.Fatalf("repeated connections counted as independent evidence: %d %v", n, ok)
	}
	seedPriorErrors(m, "p", 20, now)
	if _, _, ok := m.errorBudget("new.example.com", "p", now); !ok {
		t.Fatal("distinct validation evidence was lost")
	}
	m = &smartPriorModel{}
	seedPriorErrors(m, "p", 20, now)
	if _, n, ok := m.errorBudget("host0.example.com", "p", now); ok || n != 5 {
		t.Fatal("destination validated its own trial")
	}
	m = &smartPriorModel{}
	for i := 0; i < 6; i++ {
		m.record(fmt.Sprintf("host%d.unrelated.com", i), "p", 100, 110, now)
	}
	if _, _, ok := m.errorBudget("new.example.com", "p", now); ok {
		t.Fatal("unrelated site contributed calibration votes")
	}
}

func TestPriorLocalErrorAndConcurrentFeedback(t *testing.T) {
	m := &smartPriorModel{}
	now := time.Now()
	seedPriorErrors(m, "p", 20, now)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.record("cdn.example.com", "p", 100, 350, now)
			m.errorBudget("www.example.com", "p", now)
		}()
	}
	wg.Wait()
	budget, n, ok := m.errorBudget("www.example.com", "p", now)
	if !ok || budget < 250 || n != 7 {
		t.Fatalf("local observed error was discounted: %.0f/%d/%v", budget, n, ok)
	}
}

type priorReadConn struct{ stubConn }

func (c *priorReadConn) Read(b []byte) (int, error) { b[0] = 1; return 1, nil }

func TestPriorValidationUsesPredictionCapturedBeforeFirstRead(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	s.routeTable.UpdateTTFB("example.com", "cdn.example.com", "p", 100)
	metadata := &C.Metadata{Host: "www.example.com", NetWork: C.TCP}
	key := routeKey(metadata)
	s.routeTable.UpdateTTFB(key, metadata.Host, "anchor", 400)
	s.routeTable.SetBestProxyAndTCPProbed(key, metadata.Host, "anchor")
	s.routeTable.UpdateTTFB("example.com", "cdn.example.com", "anchor", 400)
	c := s.wrapTCPConn(&priorReadConn{}, &stubProxy{name: "p"}, metadata, 400)
	defer c.Close()
	// A peer observation arrives after capture, before this connection reads.
	s.routeTable.UpdateTTFB("example.com", "cdn.example.com", "p", 900)
	s.routeTable.UpdateTTFB("example.com", "cdn.example.com", "anchor", 9000)
	if _, err := c.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	s.priorModel.mu.Lock()
	defer s.priorModel.mu.Unlock()
	items := s.priorModel.errors["example.com\x00p"]
	if len(items) != 1 || items[0].abs < 250 {
		t.Fatalf("prediction was rewritten with later feedback: %+v", items)
	}
}

func TestPriorContextRejectsIncompatibleIncumbentHistory(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	now := time.Now()
	s.routeTable.UpdateTTFB("example.com", "www.example.com", "best", 400)
	s.routeTable.UpdateTTFB("example.com", "cdn.example.com", "best", 3000)
	s.routeTable.UpdateTTFB("example.com", "cdn.example.com", "promising", 180)
	seedPriorErrors(&s.priorModel, "promising", 20, now)
	ps := []C.Proxy{&stubProxy{name: "cheap", delay: 20}, &stubProxy{name: "promising", delay: 35}}
	if p := s.orderByReliablePrior(&businessExplorationState{calls: 2}, "example.com", "www.example.com", "best", ps, true, now); p.Name() != "cheap" {
		t.Fatal("incompatible history displaced the default candidate")
	}
}
