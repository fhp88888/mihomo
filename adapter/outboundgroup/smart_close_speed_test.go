package outboundgroup

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

type closeSpeedTestConn struct{ stubConn }

func (c *closeSpeedTestConn) Read(p []byte) (int, error) { return len(p), nil }
func (c *closeSpeedTestConn) CloseWrite() error          { return nil }

func recordedSpeed(rt *smart.RouteTable, proxy string) float64 {
	return rt.Snapshot("test").Rows[0].Domains[0].Proxies[proxy].Attributes.Speed
}

func TestSmartSpeedUpdatesOnceOnClose(t *testing.T) {
	for _, tc := range []struct {
		name   string
		sample float64
		trial  bool
		want   float64
	}{
		{"sampled", 1, false, 2800},
		{"not-sampled", math.SmallestNonzeroFloat64, false, 1000},
		{"forced-trial", math.SmallestNonzeroFloat64, true, 4000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := smart.NewRouteTable(10)
			s := &Smart{routeTable: rt, sampleRate: tc.sample}
			m := &C.Metadata{Host: "speed.example.com"}
			key, domain := routeKey(m), routeDomain(m)
			rt.UpdateSpeed(key, domain, "p", 1000)
			challenger := ""
			if tc.trial {
				challenger = "p"
			}
			conn := s.wrapTCPConnWithExploration(&closeSpeedTestConn{}, &stubProxy{name: "p"}, m, 100, "", challenger, false)
			tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 0, 0, false)
			defer statistic.DefaultManager.Leave(tracker)
			for i := 0; i < 100; i++ {
				if _, err := tracker.Read(make([]byte, 1024)); err != nil {
					t.Fatal(err)
				}
				if got := recordedSpeed(rt, "p"); got != 1000 {
					t.Fatalf("speed changed before close: %v", got)
				}
			}
			tracker.Info().MaxDownloadRate.Store(10000)
			tracker.Info().MaxUploadRate.Store(2000)
			var wg sync.WaitGroup
			for i := 0; i < 10; i++ {
				wg.Add(1)
				go func() { defer wg.Done(); _ = tracker.Close() }()
			}
			wg.Wait()
			if got := recordedSpeed(rt, "p"); got != tc.want {
				t.Fatalf("speed=%v, want one close update %v", got, tc.want)
			}
			data := s.trace.take()
			if len(data.speedBPS) != 1 || data.speedBPS[0] != 10000 || len(data.ttfbMS) != 1 {
				t.Fatalf("summary lost an unsampled observation or duplicated close: %+v", data)
			}
		})
	}
}

func TestSmartHalfCloseDoesNotFinalizeSpeed(t *testing.T) {
	rt := smart.NewRouteTable(10)
	s := &Smart{routeTable: rt, sampleRate: 1}
	m := &C.Metadata{Host: "speed.example.com"}
	rt.UpdateSpeed(routeKey(m), routeDomain(m), "p", 1000)
	conn := s.wrapTCPConn(&closeSpeedTestConn{}, &stubProxy{name: "p"}, m, 100)
	tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 0, 0, false)
	defer statistic.DefaultManager.Leave(tracker)
	tracker.Info().MaxDownloadRate.Store(10000)
	if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if got := recordedSpeed(rt, "p"); got != 1000 {
		t.Fatalf("write half-close finalized speed: %v", got)
	}
	tracker.Info().MaxDownloadRate.Store(20000)
	_ = tracker.Close()
	if got := recordedSpeed(rt, "p"); got != 4800 {
		t.Fatalf("full close lost response data: %v", got)
	}
}

func TestSmartCloseWithoutTrackerOrRateDoesNotInventSpeed(t *testing.T) {
	for _, withTracker := range []bool{false, true} {
		rt := smart.NewRouteTable(10)
		s := &Smart{routeTable: rt, sampleRate: 1}
		m := &C.Metadata{Host: "speed.example.com"}
		rt.UpdateSpeed(routeKey(m), routeDomain(m), "p", 1000)
		conn := s.wrapTCPConn(&closeSpeedTestConn{}, &stubProxy{name: "p"}, m, 100)
		if withTracker {
			tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 0, 0, false)
			defer statistic.DefaultManager.Leave(tracker)
			conn = tracker
		}
		_ = conn.Close()
		if got := recordedSpeed(rt, "p"); got != 1000 {
			t.Fatalf("missing measurement changed speed: %v", got)
		}
	}
}

func TestDownloadDoubtConsumesCompletedConnections(t *testing.T) {
	rt := smart.NewRouteTable(10)
	s := &Smart{routeTable: rt, sampleRate: 1}
	m := &C.Metadata{Host: "speed.example.com"}
	key, domain := routeKey(m), routeDomain(m)
	rt.SetBestProxyAndTCPProbed(key, domain, "p")
	for i := 0; i < 6; i++ {
		conn := s.wrapTCPConn(&closeSpeedTestConn{}, &stubProxy{name: "p"}, m, 100)
		tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 0, smartDownloadSampleBytes, false)
		speed := int64(1000000)
		if i >= 3 {
			speed = 10000
		}
		tracker.Info().MaxDownloadRate.Store(speed)
		if rt.CurrentDoubt(key, domain, time.Now()).Download {
			t.Fatal("unclosed connection raised doubt")
		}
		_ = tracker.Close()
		if got := rt.CurrentDoubt(key, domain, time.Now()).Download; got != (i == 5) {
			t.Fatalf("connection %d: download doubt=%v", i+1, got)
		}
	}
	if data := s.trace.take(); data.doubt != 1 {
		t.Fatalf("expected one raised doubt, got %d", data.doubt)
	}
}

func TestScorePromotionWaitsForCloseAndUsesExplorationEMA(t *testing.T) {
	for _, size := range []int64{smartDownloadSampleBytes, smartDownloadValidationBytes} {
		rt := smart.NewRouteTable(10)
		s := &Smart{routeTable: rt, sampleRate: 1}
		m := &C.Metadata{Host: "speed.example.com"}
		key, domain := routeKey(m), routeDomain(m)
		rt.SetBestProxyAndTCPProbed(key, domain, "a")
		rt.UpdateTTFB(key, domain, "a", 100)
		rt.UpdateSpeed(key, domain, "a", 1000000)
		rt.UpdateTTFB(key, domain, "b", 100)
		rt.UpdateSpeed(key, domain, "b", 1)
		now := time.Now()
		for i := uint64(1); i <= 3; i++ {
			rt.ObserveDoubt(key, domain, "a", 1000000, i, true, now)
		}
		for i := uint64(4); i <= 6; i++ {
			rt.ObserveDoubt(key, domain, "a", 10000, i, true, now)
		}
		rt.ObserveDoubt(key, domain, "a", 100, 1, false, now)
		conn := s.wrapTCPConnWithExploration(&closeSpeedTestConn{}, &stubProxy{name: "b"}, m, 100, "a", "b", false)
		tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 0, size, false)
		_, _ = conn.Read(make([]byte, 1))
		tracker.Info().MaxDownloadRate.Store(1000000)
		tracker.Info().MaxUploadRate.Store(9000000)
		if best, _ := rt.GetBestProxy(key, domain); best != "a" {
			t.Fatal("promoted before transfer closed")
		}
		_ = tracker.Close()
		want := "b" // Score replaces the old download-size promotion gate.
		if best, _ := rt.GetBestProxy(key, domain); best != want {
			t.Fatalf("download bytes=%d: best=%s want=%s", size, best, want)
		}
	}
}
