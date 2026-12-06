package outboundgroup

import (
	"context"
	"testing"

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
