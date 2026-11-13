package outboundgroup

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type recoveryHealthProxy struct {
	C.Proxy
	healthy       atomic.Bool
	checks        atomic.Int32
	recoverHealth atomic.Bool
}

func (p *recoveryHealthProxy) AliveForTestUrl(string) bool { return p.healthy.Load() }
func (p *recoveryHealthProxy) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	p.checks.Add(1)
	p.healthy.Store(p.recoverHealth.Load())
	return 1, nil
}

func TestSmartProviderHealthRecoveryPreservesHealthAdmission(t *testing.T) {
	for _, recoverHealth := range []bool{false, true} {
		t.Run(fmt.Sprintf("recover=%t", recoverHealth), func(t *testing.T) {
			var dials atomic.Int32
			node := &recoveryHealthProxy{Proxy: &stubProxy{name: "node", dial: func(context.Context, *C.Metadata) (C.Conn, error) { dials.Add(1); return &stubConn{}, nil }}}
			node.recoverHealth.Store(recoverHealth)
			hc := provider.NewHealthCheck([]C.Proxy{node}, "test", 1000, 0, false, nil)
			pd, err := provider.NewCompatibleProvider("shared", []C.Proxy{node}, hc)
			if err != nil {
				t.Fatal(err)
			}
			defer pd.Close()
			s, _, pc := newBestRaceSmart()
			defer pc.Close()
			s.GroupBase = NewGroupBase(GroupBaseOption{Name: "smart", Type: C.Smart, Providers: []P.ProxyProvider{pd}})
			metadata := &C.Metadata{Host: "example.com"}
			conn, err := s.tcpRoute(context.Background(), metadata)
			if recoverHealth {
				if err != nil || conn == nil {
					t.Fatalf("recovered TCP route: %v", err)
				}
				_ = conn.Close()
			} else {
				if err == nil || conn != nil {
					t.Fatal("unhealthy node must not be dialed")
				}
				// A second Smart group shares the provider's deadline, not a new timer.
				other, _, otherPC := newBestRaceSmart()
				defer otherPC.Close()
				other.GroupBase = NewGroupBase(GroupBaseOption{Name: "other", Type: C.Smart, Providers: []P.ProxyProvider{pd}})
				for i := 0; i < 50; i++ {
					_, _ = other.tcpRoute(context.Background(), metadata)
				}
				if node.checks.Load() != 1 {
					t.Fatal("shared provider spawned repeated checks")
				}
			}
			pc.wg.Wait()
			want := int32(0)
			if recoverHealth {
				want = 1
			}
			if dials.Load() != want {
				t.Fatalf("destination dials = %d, want %d", dials.Load(), want)
			}
		})
	}
}

func TestSmartResumesAfterProviderNetworkEvent(t *testing.T) {
	var dials atomic.Int32
	node := &recoveryHealthProxy{Proxy: &stubProxy{name: "node", dial: func(context.Context, *C.Metadata) (C.Conn, error) {
		dials.Add(1)
		return &stubConn{}, nil
	}}}
	proxies := []C.Proxy{node}
	pd, err := provider.NewCompatibleProvider("shared", proxies, provider.NewHealthCheck(proxies, "test", 1000, 0, false, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer pd.Close()
	s, _, pc := newBestRaceSmart()
	defer pc.Close()
	s.GroupBase = NewGroupBase(GroupBaseOption{Name: "smart", Type: C.Smart, Providers: []P.ProxyProvider{pd}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	metadata := &C.Metadata{Host: "example.com"}

	if conn, err := s.tcpRoute(ctx, metadata); err == nil || conn != nil {
		t.Fatal("offline node admitted")
	}
	node.recoverHealth.Store(true)
	if conn, err := s.tcpRoute(ctx, metadata); err == nil || conn != nil {
		t.Fatal("traffic alone bypassed the provider's backoff")
	}
	pd.OnNetworkAvailable()
	conn, err := s.tcpRoute(ctx, metadata)
	if err != nil || conn == nil {
		t.Fatalf("routing did not resume after the network event: %v", err)
	}
	_ = conn.Close()
	if node.checks.Load() != 2 || dials.Load() != 1 {
		t.Fatalf("checks=%d, dials=%d, want two checks and one business dial", node.checks.Load(), dials.Load())
	}
}

func TestSmartUDPProviderHealthRecoveryPreservesHealthAdmission(t *testing.T) {
	for _, recoverHealth := range []bool{false, true} {
		t.Run(fmt.Sprintf("recover=%t", recoverHealth), func(t *testing.T) {
			udp := &udpErrorProxy{stubProxy: &stubProxy{name: "udp"}}
			node := &recoveryHealthProxy{Proxy: udp}
			node.recoverHealth.Store(recoverHealth)
			hc := provider.NewHealthCheck([]C.Proxy{node}, "test", 1000, 0, false, nil)
			pd, err := provider.NewCompatibleProvider("shared-udp", []C.Proxy{node}, hc)
			if err != nil {
				t.Fatal(err)
			}
			defer pd.Close()
			s, _, pc := newBestRaceSmart()
			defer pc.Close()
			s.GroupBase = NewGroupBase(GroupBaseOption{Name: "smart", Type: C.Smart, Providers: []P.ProxyProvider{pd}})
			conn, err := s.udpRoute(context.Background(), &C.Metadata{Host: "example.com"})
			if err == nil || conn != nil {
				t.Fatal("real UDP failure should propagate")
			}
			want := 0
			if recoverHealth {
				want = 1
			}
			if udp.calls != want || node.checks.Load() != 1 {
				t.Fatalf("dials=%d checks=%d", udp.calls, node.checks.Load())
			}
		})
	}
}
