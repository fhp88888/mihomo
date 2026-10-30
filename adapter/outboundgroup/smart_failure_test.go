package outboundgroup

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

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
