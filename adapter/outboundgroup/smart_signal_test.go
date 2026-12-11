package outboundgroup

import (
	"context"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

// stubPacketConn is a successful PacketConn; only the methods Smart calls on
// the dial path are implemented.
type stubPacketConn struct{ C.PacketConn }

func (stubPacketConn) AppendToChains(C.ProxyAdapter) {}
func (stubPacketConn) Close() error                  { return nil }

type udpOKProxy struct{ *stubProxy }

func (p *udpOKProxy) SupportUDP() bool { return true }
func (p *udpOKProxy) ListenPacketContext(context.Context, *C.Metadata) (C.PacketConn, error) {
	return stubPacketConn{}, nil
}

func routeAttrs(t *testing.T, rt *smart.RouteTable, key, domain, proxy string) (smart.DomainSnapshot, smart.ProxyAttributes) {
	t.Helper()
	for _, row := range rt.Snapshot("").Rows {
		if row.Key != key {
			continue
		}
		for _, d := range row.Domains {
			if d.Name == domain {
				return d, d.Proxies[proxy].Attributes
			}
		}
	}
	return smart.DomainSnapshot{}, smart.ProxyAttributes{}
}

// A UDP PacketConn proves no path to the target, so it must update only the
// UDP best and leave TCP latency and failure evidence untouched.
func TestSmartUDPDialWritesOnlyUDPBest(t *testing.T) {
	node := &udpOKProxy{stubProxy: &stubProxy{name: "udp"}}
	s := newResponseSmart(t, node)
	m := &C.Metadata{Host: "udp.example.com", DstPort: 443, NetWork: C.UDP}
	key, domain := routeKey(m), routeDomain(m)
	s.routeTable.UpdateLatency(key, domain, node.Name(), 250)
	s.routeTable.MarkFailed(key, node.Name(), domain, 1)
	_, before := routeAttrs(t, s.routeTable, key, domain, node.Name())

	pc, err := s.udpRoute(context.Background(), m)
	if err != nil || pc == nil {
		t.Fatalf("udpRoute: pc=%v err=%v", pc, err)
	}
	d, after := routeAttrs(t, s.routeTable, key, domain, node.Name())
	if after.Latency != before.Latency || after.FailedCount != before.FailedCount {
		t.Fatalf("UDP dial changed TCP evidence: before=%+v after=%+v", before, after)
	}
	if d.UDPBestProxy != node.Name() {
		t.Fatalf("UDP best = %q, want %q", d.UDPBestProxy, node.Name())
	}
	if d.BestProxy != "" {
		t.Fatalf("UDP dial wrote TCP best %q", d.BestProxy)
	}
}

// A manual selection is the user's choice. It may record measurements, but
// it must not become the learned TCP best for automatic routing later.
func TestSmartManualSelectionDoesNotWriteBest(t *testing.T) {
	node := &stubProxy{name: "manual", dial: func(context.Context, *C.Metadata) (C.Conn, error) {
		return &stubConn{}, nil
	}}
	s, rt, _ := newBestRaceSmart()
	m := &C.Metadata{Host: "manual.example.com", DstPort: 443}
	key, domain := routeKey(m), routeDomain(m)

	conn, err := s.dialAndWrap(context.Background(), node, m, key, domain)
	if err != nil || conn == nil {
		t.Fatalf("dialAndWrap: conn=%v err=%v", conn, err)
	}
	if best, ok := rt.GetBestProxy(key, domain); ok {
		t.Fatalf("manual selection wrote best %q", best)
	}
	if d, _ := routeAttrs(t, rt, key, domain, node.Name()); d.Proxies[node.Name()].UseCount == 0 {
		t.Fatal("manual selection did not record its measurement")
	}
}

// The promotion margin applies where traffic is decided: a challenger within
// the margin never leads, however long since the incumbent was evaluated.
func TestSmartRouteOrderAppliesMarginAtActuator(t *testing.T) {
	s, rt, pc := newBestRaceSmart()
	defer pc.Close()
	a, b := &stubProxy{name: "a", delay: 30}, &stubProxy{name: "b", delay: 20}
	ps := []C.Proxy{a, b}
	key, domain := "k", "d.example"
	rt.SetBestProxyAndTCPProbed(key, domain, "a")
	rt.UpdateTTFB(key, domain, "a", 100)
	rt.UpdateTTFB(key, domain, "b", 98) // ranks first, but within 5%

	ordered, incumbent := s.routeOrder(key, domain, ps)
	if incumbent != "a" || ordered[0].Name() != "a" || len(ordered) != 2 {
		t.Fatalf("near-equal challenger led: %v incumbent=%q", namesOf(ordered), incumbent)
	}

	for i := 0; i < 10; i++ {
		rt.UpdateTTFB(key, domain, "b", 50)
	}
	ordered, incumbent = s.routeOrder(key, domain, ps)
	if incumbent != "a" || ordered[0].Name() != "b" {
		t.Fatalf("clear winner did not lead: %v incumbent=%q", namesOf(ordered), incumbent)
	}
	if best, _ := rt.GetBestProxy(key, domain); best != "a" {
		t.Fatal("ordering moved the Best label before close")
	}
}

// Throughput measured on one side only is not a numeric advantage.
func TestSmartChallengerMarginIgnoresOneSidedSpeed(t *testing.T) {
	rt := smart.NewRouteTable(10)
	key, domain := "k", "d"
	rt.SetBestProxyAndTCPProbed(key, domain, "a")
	rt.UpdateTTFB(key, domain, "a", 100)
	rt.UpdateTTFB(key, domain, "b", 100)
	rt.UpdateSpeed(key, domain, "b", 50*1024*1024)
	if rt.ChallengerClearsMargin(key, domain, "a", "b") {
		t.Fatal("one-sided speed sample cleared the margin")
	}
	rt.UpdateSpeed(key, domain, "a", 100*1024)
	if !rt.ChallengerClearsMargin(key, domain, "a", "b") {
		t.Fatal("comparable speed advantage ignored")
	}
	if rt.ChallengerClearsMargin(key, domain, "a", "cold") {
		t.Fatal("unmeasured challenger cleared the margin")
	}
}

// On a bulk bucket a first-read advantage alone does not move traffic away
// from an incumbent whose speed is measured; elsewhere it still does.
func TestSmartChallengerMarginBulkNeedsSpeed(t *testing.T) {
	rt := smart.NewRouteTable(10)
	key, domain := "k", "d"
	rt.SetBestProxyAndTCPProbed(key, domain, "a")
	rt.UpdateTTFB(key, domain, "a", 300)
	rt.UpdateSpeed(key, domain, "a", 1024*1024)
	rt.UpdateTTFB(key, domain, "b", 100)
	if !rt.ChallengerClearsMargin(key, domain, "a", "b") {
		t.Fatal("first-read advantage ignored before any bulk transfer")
	}
	rt.NoteBulkTransfer(key, domain)
	if rt.ChallengerClearsMargin(key, domain, "a", "b") {
		t.Fatal("first-read-only challenger cleared the margin on a bulk bucket")
	}
	rt.UpdateSpeed(key, domain, "b", 1024*1024)
	if !rt.ChallengerClearsMargin(key, domain, "a", "b") {
		t.Fatal("measured challenger lost a comparable advantage on a bulk bucket")
	}
}

// The review slot measures the node with the oldest evidence before the
// runner-up by score, so a node slowed by a past transient is re-measured.
func TestSmartReviewPrefersStaleEvidence(t *testing.T) {
	s := businessExplorationTestSmart()
	defer s.raceCoordinator.Close()
	key, domain := "k", "d"
	rt := s.routeTable
	rt.SetBestProxyAndTCPProbed(key, domain, "best")
	rt.UpdateTTFB(key, domain, "best", 100)
	rt.UpdateTTFB(key, domain, "runner", 110)
	rt.UpdateTTFB(key, domain, "stale", 120)
	rt.RestoreRow(key, domain, "stale", smart.PersistedCell{TTFB: 120, HasTTFBSample: true,
		TTFBAt: time.Now().Add(-time.Hour).Unix()})
	st := &businessExplorationState{tried: map[string]bool{"runner": true, "stale": true}, inflight: map[string]int{}}
	ps := []C.Proxy{&stubProxy{name: "best", delay: 20}, &stubProxy{name: "runner", delay: 25}, &stubProxy{name: "stale", delay: 30}}
	if p := s.selectBusinessChallenger(st, key, domain, "best", ps, false); p == nil || p.Name() != "stale" {
		t.Fatalf("review chose %v, want stale", p)
	}
	rt.UpdateTTFB(key, domain, "stale", 120)
	if p := s.selectBusinessChallenger(st, key, domain, "best", ps, false); p == nil || p.Name() != "runner" {
		t.Fatalf("fresh evidence: review chose %v, want runner", p)
	}
}
