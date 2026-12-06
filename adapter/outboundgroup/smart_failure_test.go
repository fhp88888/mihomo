package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

func failureTestSmart() *Smart {
	rt := smart.NewRouteTable(10)
	rt.UpdateLatency("k", "d", "a", 10)
	rt.SetBestProxyAndTCPProbed("k", "d", "a")
	return &Smart{routeTable: rt}
}

func TestSmartFailureConfirmation(t *testing.T) {
	now := time.Now()
	item := smartPendingFailure{key: "k", domain: "d", proxy: "a", udp: false, penalty: 1}
	for _, tc := range []struct {
		name, witness string
		delay         time.Duration
		want          float64
	}{
		{"different node", "b", time.Millisecond, 1},
		{"same node", "a", time.Millisecond, 0},
		{"expired", "b", smartFailureConfirmationWindow, 0},
		{"earlier success", "b", -time.Millisecond, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := failureTestSmart()
			s.pendingFailureAt(item, now)
			if got := s.routeTable.ProxyFailedCount("k", "d", "a"); got != 0 {
				t.Fatal(got)
			}
			if best, _ := s.routeTable.GetBestProxy("k", "d"); best != "a" {
				t.Fatal("pending cleared best")
			}
			s.confirmFailuresAt(tc.witness, now.Add(tc.delay))
			if got := s.routeTable.ProxyFailedCount("k", "d", "a"); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
			if tc.want > 0 {
				s.confirmFailuresAt("c", now.Add(2*time.Millisecond))
				if got := s.routeTable.ProxyFailedCount("k", "d", "a"); got != 1 {
					t.Fatal("double confirmation", got)
				}
			}
		})
	}
}

func TestSmartFailureExpiryBurstAndBounds(t *testing.T) {
	s := failureTestSmart()
	now := time.Now()
	item := smartPendingFailure{key: "k", domain: "d", proxy: "a", udp: false, penalty: 1}
	for i := 0; i < 100; i++ {
		s.pendingFailureAt(item, now.Add(time.Duration(i)*time.Millisecond))
	}
	if len(s.failureTracker.pending) != 1 {
		t.Fatal("burst not coalesced")
	}
	s.confirmFailuresAt("b", now.Add(smartFailureConfirmationWindow))
	if got := s.routeTable.ProxyFailedCount("k", "d", "a"); got != 0 {
		t.Fatal("burst extended expiry", got)
	}
	for i := 0; i < smartMaxPendingFailures+20; i++ {
		item.domain = fmt.Sprint(i)
		s.pendingFailureAt(item, now)
	}
	if len(s.failureTracker.pending) != smartMaxPendingFailures {
		t.Fatal("unbounded pending")
	}
	s.confirmFailuresAt("b", now.Add(smartFailureConfirmationWindow))
	if len(s.failureTracker.pending) != 0 {
		t.Fatal("expired references retained")
	}
}

func TestSmartDialFailureThenOtherConnectionSuccess(t *testing.T) {
	s := failureTestSmart()
	m := &C.Metadata{Host: "d", DstIPASN: "1"}
	key := routeKey(m)
	s.routeTable.UpdateLatency(key, "d", "a", 10)
	bad := &stubProxy{name: "a", dial: func(context.Context, *C.Metadata) (C.Conn, error) { return nil, context.DeadlineExceeded }}
	_, _, _ = s.dialTCP(context.Background(), bad, m, key)
	if got := s.routeTable.ProxyFailedCount(key, "d", "a"); got != 0 {
		t.Fatal("immediate penalty", got)
	}
	good := &stubProxy{name: "b", dial: func(context.Context, *C.Metadata) (C.Conn, error) { return &stubConn{}, nil }}
	conn, _, err := s.dialTCP(context.Background(), good, &C.Metadata{Host: "other"}, "other")
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if got := s.routeTable.ProxyFailedCount(key, "d", "a"); got != 1 {
		t.Fatal("missing confirmation", got)
	}
}

func TestSmartShutdownNeverPenalizes(t *testing.T) {
	s := failureTestSmart()
	s.deferFailure("k", "d", "a", false, 1)
	ctx, cancel := context.WithCancel(context.Background())
	s.ctx = ctx
	cancel()
	s.confirmFailures("b")
	if got := s.routeTable.ProxyFailedCount("k", "d", "a"); got != 0 {
		t.Fatal("shutdown penalty", got)
	}
	if len(s.failureTracker.pending) != 0 {
		t.Fatal("shutdown retained pending")
	}
}

func TestSmartFailureConcurrentConfirmation(t *testing.T) {
	s := failureTestSmart()
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.deferFailure("k", "d", "a", false, 1)
			s.confirmFailures("b")
		}()
	}
	wg.Wait()
	if got := s.routeTable.ProxyFailedCount("k", "d", "a"); got < 1 || got > 10 {
		t.Fatal(got)
	}
}

func TestSmartFailureOtherGroupCannotConfirm(t *testing.T) {
	a, b := failureTestSmart(), failureTestSmart()
	a.deferFailure("k", "d", "a", false, 1)
	b.confirmFailures("b")
	if got := a.routeTable.ProxyFailedCount("k", "d", "a"); got != 0 {
		t.Fatal("cross group penalty", got)
	}
	if len(a.failureTracker.pending) != 1 {
		t.Fatal("cross group observation changed pending")
	}
}

type missingInterfaceDialer struct{}

func (missingInterfaceDialer) DialContext(context.Context, string, string) (net.Conn, error) {
	return nil, errors.Join(iface.ErrIfaceNotFound, iface.ErrIfaceNotFound)
}

func (missingInterfaceDialer) ListenPacket(context.Context, string, string, netip.AddrPort) (net.PacketConn, error) {
	return nil, iface.ErrIfaceNotFound
}

func TestSmartInterfaceFailurePreservesBestAfterRecovery(t *testing.T) {
	s := failureTestSmart()
	m := &C.Metadata{DstIP: netip.MustParseAddr("192.0.2.1"), DstPort: 443}
	key, domain := routeKey(m), routeDomain(m)
	opt := outbound.BasicOption{DialerForAPI: missingInterfaceDialer{}}
	const uuid = "0023cdf6-e2ab-4a2e-86e4-348c469d45ce"
	ss, err := outbound.NewShadowSocks(outbound.ShadowSocksOption{
		BasicOption: opt, Name: "ss", Server: "192.0.2.2", Port: 443,
		Cipher: "aes-128-gcm", Password: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	vmess, err := outbound.NewVmess(outbound.VmessOption{
		BasicOption: opt, Name: "vmess", Server: "192.0.2.2", Port: 443,
		Cipher: "auto", UUID: uuid,
	})
	if err != nil {
		t.Fatal(err)
	}
	vless, err := outbound.NewVless(outbound.VlessOption{
		BasicOption: opt, Name: "vless", Server: "192.0.2.2", Port: 443, UUID: uuid,
	})
	if err != nil {
		t.Fatal(err)
	}
	s.routeTable.SetBestProxyAndTCPProbed(key, domain, ss.Name())
	nodes := []C.ProxyAdapter{ss, vmess, vless}
	for _, node := range nodes {
		_, _, err := s.dialTCP(context.Background(), adapter.NewProxy(node), m, key)
		if !errors.Is(err, iface.ErrIfaceNotFound) {
			t.Errorf("%s lost the interface error: %v", node.Name(), err)
		}
	}
	witness := &stubProxy{name: "witness", dial: businessExplorationStubDial}
	conn, _, err := s.dialTCP(context.Background(), witness, m, key)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	for _, node := range nodes {
		if got := s.routeTable.ProxyFailedCount(key, domain, node.Name()); got != 0 {
			t.Errorf("%s failure count = %v, want 0", node.Name(), got)
		}
	}
	if best, _ := s.routeTable.GetBestProxy(key, domain); best != ss.Name() {
		t.Fatalf("best = %q, want %q", best, ss.Name())
	}
	conn, err = s.raceAndWrapPolicy(context.Background(), m, key, domain,
		[]C.Proxy{adapter.NewProxy(ss), witness}, smartFirstDialWindow, nil, ss.Name(), "")
	if err != nil || conn == nil {
		t.Fatalf("healthy TCP fallback failed: %v", err)
	}
	conn.Close()
	if best, _ := s.routeTable.GetBestProxy(key, domain); best != witness.Name() {
		t.Fatalf("fallback best = %q, want %q", best, witness.Name())
	}
}

func TestSmartUDPInterfaceFailureDoesNotPenalizeBest(t *testing.T) {
	best := &udpErrorProxy{
		stubProxy: &stubProxy{name: "best", delay: 1},
		err:       fmt.Errorf("packet listen: %w", iface.ErrIfaceNotFound),
	}
	fallback := &udpErrorProxy{stubProxy: &stubProxy{name: "fallback", delay: 2}}
	base := NewGroupBase(GroupBaseOption{Name: "smart", Type: C.Smart})
	base.providerProxies = []C.Proxy{best, fallback}
	rt := smart.NewRouteTable(10)
	s := &Smart{GroupBase: base, testUrl: "test", routeTable: rt}
	m := &C.Metadata{Host: "example.com"}
	key, domain := routeKey(m), routeDomain(m)
	rt.SetUDPBestProxy(key, domain, best.Name(), true)

	if _, err := s.udpRoute(context.Background(), m); err == nil {
		t.Fatal("expected both UDP nodes to fail")
	}
	if best.calls != 1 || fallback.calls != 1 {
		t.Fatalf("dial attempts = (%d, %d), want (1, 1)", best.calls, fallback.calls)
	}
	s.confirmFailures("witness")
	if got := rt.ProxyFailedCount(key, domain, best.Name()); got != 0 {
		t.Fatalf("failure count = %v, want 0", got)
	}
	if got, _ := rt.GetUDPBestProxyIfFresh(key, domain, time.Minute); got != best.Name() {
		t.Fatalf("UDP best = %q, want %q", got, best.Name())
	}
}

func TestSmartStalledExclusionNeedsNewSameHostResponse(t *testing.T) {
	s := newResponseSmart(t, newResponseProxy("a", 200), newResponseProxy("b", 200))
	now := time.Now()
	s.pendingFailureAt(smartPendingFailure{key: "asn", domain: "a.example", proxy: "a", stalled: true}, now)
	s.confirmFailuresAt("b", now.Add(time.Second))
	s.confirmStalled("b.example", "b", now.Add(time.Second), now.Add(2*time.Second))
	s.confirmStalled("a.example", "b", now.Add(-time.Second), now.Add(2*time.Second))
	if s.nodeBlocked("a.example", "a") {
		t.Fatal("dial or unrelated first byte confirmed stall")
	}
	s.confirmStalled("a.example", "b", now.Add(time.Second), now.Add(2*time.Second))
	nodes, _ := s.store.GetHostStatus(s.Name(), s.configName, "a.example", s.maxFailedTimes)
	if nodes["a"] != smart.HostStatusStalled {
		t.Fatal("new peer connection to the same site did not confirm stall")
	}
}

func TestSmartRetransmissionExclusionRequiresDistinctSockets(t *testing.T) {
	s := newResponseSmart(t, newResponseProxy("a", 200))
	now := time.Now()
	s.noteHighRetransmission("a.example", "a", 1, now)
	s.noteHighRetransmission("a.example", "a", 1, now.Add(time.Second))
	if s.nodeBlocked("a.example", "a") {
		t.Fatal("repeated evidence from one socket excluded the node")
	}
	s.noteHighRetransmission("a.example", "a", 2, now.Add(2*time.Second))
	nodes, _ := s.store.GetHostStatus(s.Name(), s.configName, "a.example", s.maxFailedTimes)
	if nodes["a"] != smart.HostStatusHighRetransmission {
		t.Fatal("distinct sockets did not confirm high retransmission")
	}
}

func TestSmartStalledWitnessUsesDialStart(t *testing.T) {
	a, b := newResponseProxy("a", 200), newResponseProxy("b", 200)
	s := newResponseSmart(t, a, b)
	const domain = "stalled.example"
	now := time.Now()
	s.pendingFailureAt(smartPendingFailure{key: "TARGET:" + domain, domain: domain, proxy: a.Name(), stalled: true}, now.Add(-time.Second))
	for _, tc := range []struct {
		dialStarted time.Time
		excluded    bool
	}{
		{now.Add(-2 * time.Second), false},
		{now, true},
	} {
		conn := &tcpTimingConn{
			Conn:        &firstReadResultConn{results: []firstReadResult{{n: 1}}},
			dialStarted: tc.dialStarted,
		}
		wrapped := s.wrapTCPConn(conn, b, &C.Metadata{Host: domain}, 1)
		if n, err := wrapped.Read(make([]byte, 1)); n != 1 || err != nil {
			t.Fatalf("invalid witness read: %d, %v", n, err)
		}
		_ = wrapped.Close()
		if s.nodeBlocked(domain, a.Name()) != tc.excluded {
			t.Fatalf("unexpected exclusion for dial started at %s", tc.dialStarted)
		}
	}
}
