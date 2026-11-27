package outboundgroup

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	stdhttp "net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/http"
	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

func TestSmartRestoreFiltersLiveSetBeforeApplyingCellCapacity(t *testing.T) {
	s := newResponseSmart(t, newResponseProxy("p00", 200))
	var ops []smart.StoreOperation
	put := func(kind int, key string, value any) {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		ops = append(ops, smart.StoreOperation{Type: kind, Group: s.Name(), Config: s.configName, Target: key, Data: data})
	}
	put(smart.OpSaveRouteMeta, smart.RouteTableMetaKey, smart.PersistedTable{Rows: []string{"old.test", "one.test", "two.test"}})
	for _, key := range []string{"old.test", "one.test", "two.test", "stale.test"} {
		pr := smart.PersistedRow{Domains: make(map[string]smart.PersistedDomain)}
		for d := 0; d < 55; d++ {
			domain := fmt.Sprintf("d%03d.%s", d, key)
			pd := smart.PersistedDomain{TCPBestProxy: "p00"}
			for p := 0; p < smart.MaxProxyCellsPerDomain; p++ {
				name := fmt.Sprintf("p%02d", p)
				pd.Proxies = append(pd.Proxies, name)
				put(smart.OpSaveRoute, key+"/"+domain+"/"+name, smart.PersistedCell{TTFB: 123, HasTTFBSample: true})
			}
			pr.Domains[domain] = pd
			put(smart.OpSaveRoute, key+"/"+domain+"/evicted", smart.PersistedCell{TTFB: 999, HasTTFBSample: true})
		}
		put(smart.OpSaveRouteMeta, key, pr)
		put(smart.OpSaveRoute, key+"/evicted."+key+"/p00", smart.PersistedCell{TTFB: 999, HasTTFBSample: true})
	}
	if err := s.store.BatchSave(ops); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		rt := smart.NewRouteTable(2)
		s.restoreRouteTable(rt, s.configName)
		snapshot := rt.Snapshot(s.Name())
		if len(snapshot.Rows) != 2 {
			t.Fatalf("restored %d rows", len(snapshot.Rows))
		}
		for _, row := range snapshot.Rows {
			if row.Key != "one.test" && row.Key != "two.test" {
				t.Fatalf("evicted row resurrected: %s", row.Key)
			}
			if len(row.Domains) != 55 {
				t.Fatalf("domain capacity changed: %d", len(row.Domains))
			}
			for _, domain := range row.Domains {
				if strings.HasPrefix(domain.Name, "evicted.") {
					t.Fatalf("evicted domain resurrected: %s", domain.Name)
				}
				if len(domain.Proxies) != smart.MaxProxyCellsPerDomain || domain.Proxies["p00"].Attributes.TTFB != 123 || domain.Proxies["evicted"].Name != "" {
					t.Fatalf("cell recovery truncated or lost best: %+v", domain)
				}
			}
		}
	}
}

type responseTestProxy struct {
	*stubProxy
	status atomic.Int32
	probes atomic.Int32
	wait   func(context.Context)
}

func (p *responseTestProxy) StatusProbe(ctx context.Context, url string, _ netip.Addr) (*smart.ProbeResult, error) {
	p.probes.Add(1)
	if p.wait != nil {
		p.wait(ctx)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return &smart.ProbeResult{StatusCode: int(p.status.Load()), Header: http.Header{}}, nil
}
func newResponseSmart(t *testing.T, nodes ...C.Proxy) *Smart {
	t.Helper()
	// Initialise the singleton in a temporary home before substituting the test
	// DB, so these integration tests never open the user's actual cache file.
	home := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	cachefile.GetSmartStore()
	C.SetHomeDir(home)
	testDir := t.TempDir()
	db, err := bbolt.Open(filepath.Join(testDir, "smart.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	store := smart.NewStore(db)
	hc := provider.NewHealthCheck(nodes, "test", 1000, 0, false, nil)
	pd, err := provider.NewCompatibleProvider("response", nodes, hc)
	if err != nil {
		t.Fatal(err)
	}
	s, _, pc := newBestRaceSmart()
	s.GroupBase = NewGroupBase(GroupBaseOption{Name: "response-smart", Type: C.Smart, Providers: []P.ProxyProvider{pd}, EmptyFallback: &stubProxy{name: "fallback"}})
	s.store = store
	s.configName = filepath.Base(filepath.Dir(testDir)) + "-" + filepath.Base(testDir)
	s.ctx, s.cancel = context.WithCancel(context.Background())
	t.Cleanup(func() {
		s.responseMu.Lock()
		s.responseClosed = true
		s.responseMu.Unlock()
		s.cancel()
		s.responseWG.Wait()
		pc.Close()
		pd.Close()
		db.Close()
	})
	return s
}
func newResponseProxy(name string, status int) *responseTestProxy {
	p := &responseTestProxy{stubProxy: &stubProxy{name: name, dial: func(context.Context, *C.Metadata) (C.Conn, error) { return &stubConn{}, nil }}}
	p.status.Store(int32(status))
	return p
}
func probeResponse(t *testing.T, s *Smart, p C.Proxy, m *C.Metadata) {
	t.Helper()
	s.probeAfterClose(m, p)
	s.responseWG.Wait()
}

func TestSmartResponseRefusalChangesEligibilityNotQuality(t *testing.T) {
	bad := newResponseProxy("bad", 429)
	good := newResponseProxy("good", 200)
	s := newResponseSmart(t, bad, good)
	m := &C.Metadata{Host: "api.example.com", DstPort: 443, DstIPASN: "13335"}
	key, domain := routeKey(m), routeDomain(m)
	s.routeTable.UpdateLatency(key, domain, bad.Name(), 1)
	s.routeTable.IncrementUseCount(key, domain, bad.Name())
	s.routeTable.SetBestProxyAndTCPProbed(key, domain, bad.Name())
	probeResponse(t, s, bad, m)
	if bad.probes.Load() != 1 {
		t.Fatal("probe did not run")
	}
	if s.Unwrap(m, false).Name() != good.Name() {
		t.Fatal("cached best bypassed HTTP avoidance")
	}
	conn, err := s.tcpRoute(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	best, _ := s.routeTable.GetBestProxy(key, domain)
	if best != good.Name() {
		t.Fatalf("TCP selected refused node: %s", best)
	}
	if s.routeTable.ProxyFailedCount(key, domain, bad.Name()) != 0 {
		t.Fatal("HTTP refusal changed transport FailedCount")
	}
	nodes := s.responseCandidates(&C.Metadata{Host: "unrelated.example.com", DstIPASN: "13335"}, []C.Proxy{bad, good}, true)
	if len(nodes) != 2 {
		t.Fatal("refusal leaked across same ASN")
	}
	s.selected = bad.Name()
	if s.Unwrap(m, false).Name() != bad.Name() {
		t.Fatal("manual selection was overridden")
	}
	conn, err = s.tcpRoute(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if len(s.responseCandidates(m, []C.Proxy{bad, good}, true)) != 2 {
		t.Fatal("manual selection admission changed")
	}
	s.selected = ""
	// A confirmed reachable answer clears the separate avoidance state.
	clone := m.Clone()

	s.applyNodeAnswer(clone, bad, smart.ClassifyResponse(200, nil, nil, time.Now()))
	if len(s.responseCandidates(m, []C.Proxy{bad, good}, true)) != 2 {
		t.Fatal("successful recheck failed to restore eligibility")
	}
}

func TestSmartResponseCloseHookAndLimits(t *testing.T) {
	p := newResponseProxy("node", 429)
	s := newResponseSmart(t, p)
	m := &C.Metadata{Host: "tiny.example.com", DstPort: 443}
	rt := s.routeTable
	key, domain := routeKey(m), routeDomain(m)
	rt.UpdateLatency(key, domain, p.Name(), 10)
	c := s.wrapTCPConn(&stubConn{}, p, m, 10)
	tracker := statistic.NewTCPTracker(c, statistic.DefaultManager, m, nil, 1, 1024, false)
	tracker.Close()
	s.responseWG.Wait()
	if p.probes.Load() != 1 {
		t.Fatal("close hook did not probe tiny HTTPS response")
	}
	if nodes, _ := s.store.GetHostStatus(s.Name(), s.configName, routeDomain(m), s.maxFailedTimes); nodes[p.Name()] != 2 {
		t.Fatal("429 did not record an exclusion")
	}
	probeResponse(t, s, p, m)
	if p.probes.Load() != 1 {
		t.Fatal("repeat connection bypassed node throttle")
	}
	// A normal-size transfer and internal connections must not cause probes.
	for _, tc := range []struct {
		host     string
		download int64
		kind     C.Type
	}{
		{"large.example.com", 1 << 20, 0}, {"internal.example.com", 0, C.INNER},
	} {
		meta := &C.Metadata{Host: tc.host, DstPort: 443, Type: tc.kind}
		c := s.wrapTCPConn(&stubConn{}, p, meta, 10)
		tracker := statistic.NewTCPTracker(c, statistic.DefaultManager, meta, nil, 1, tc.download, false)
		tracker.Close()
		s.responseWG.Wait()
	}
	if p.probes.Load() != 1 {
		t.Fatal("unnecessary response probe")
	}
	if conn, err := s.tcpRoute(context.Background(), m); err != nil || conn == nil {
		t.Fatalf("all refused nodes did not reopen a business route: %v", err)
	} else {
		conn.Close()
	}
}

func TestSmartResponseUDPAdmissionAndShutdown(t *testing.T) {
	bad := &udpErrorProxy{stubProxy: &stubProxy{name: "bad"}}
	good := &udpErrorProxy{stubProxy: &stubProxy{name: "good"}}
	s := newResponseSmart(t, bad, good)
	m := &C.Metadata{Host: "udp.example.com", DstPort: 443}
	clone := m.Clone()

	s.applyNodeAnswer(clone, bad, smart.ClassifyResponse(429, nil, nil, time.Now()))
	_, _ = s.udpRoute(context.Background(), m)
	if bad.calls != 0 || good.calls != 1 {
		t.Fatalf("UDP admission bypass: bad=%d good=%d", bad.calls, good.calls)
	}
	// A probe canceled during shutdown must never persist a fresh refusal.
	p := newResponseProxy("node", 429)
	started := make(chan struct{})
	p.wait = func(ctx context.Context) { close(started); <-ctx.Done() }
	other := newResponseSmart(t, p)
	meta := &C.Metadata{Host: "shutdown.example.com"}
	other.probeAfterClose(meta, p)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("probe did not start")
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	if len(other.responseCandidates(meta, []C.Proxy{p}, true)) != 1 {
		t.Fatal("shutdown recorded probe cancellation as a refusal")
	}
	other.responseMu.Lock()
	other.responseClosed = true
	other.responseMu.Unlock()
	other.probeAfterClose(&C.Metadata{Host: "after-close.example.com"}, p)
	if p.probes.Load() != 1 {
		t.Fatal("probe started after shutdown")
	}
}

// Exercise Alpha's real proxy HTTP/TLS transport, not only a fake StatusProber.
func TestSmartResponseRealTLSProbe(t *testing.T) {
	var status atomic.Int32
	server := httptest.NewTLSServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		if r.URL.Path != "/robots.txt" {
			t.Errorf("unexpected probe path: %s", r.URL.Path)
		}
		switch status.Load() {
		case 429:
			w.Header().Set("Retry-After", "120")
		case 302:
			w.Header().Set("Location", "https://unrelated.invalid/")
		}
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte("probe response"))
	}))
	defer server.Close()
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := ca.AddCertificate(string(cert)); err != nil {
		t.Fatal(err)
	}
	defer ca.ResetCertificate()
	proxy := adapter.NewProxy(outbound.NewDirect())
	spare := newResponseProxy("spare", 200)
	s := newResponseSmart(t, proxy, spare)
	host := strings.TrimPrefix(server.URL, "https://")
	m := &C.Metadata{Host: host}
	for _, tc := range []struct {
		status int
		action smart.VerdictAction
	}{
		{429, smart.VerdictRecord}, {302, smart.VerdictIgnore}, {403, smart.VerdictReachable}, {200, smart.VerdictReachable},
	} {
		status.Store(int32(tc.status))
		verdict := s.probeVerdict(proxy, smart.ProbeTarget{Authority: host})
		if verdict.Action != tc.action {
			t.Fatalf("status=%d verdict=%+v", tc.status, verdict)
		}
		if tc.status == 429 && verdict.TTL != 2*time.Minute {
			t.Fatal("real Retry-After ignored")
		}
		s.applyNodeAnswer(m, proxy, verdict)
		nodes := s.responseCandidates(m, []C.Proxy{proxy, spare}, true)
		if tc.action == smart.VerdictRecord && (len(nodes) != 1 || nodes[0] != spare) {
			t.Fatal("real refusal not recorded")
		}
		if tc.action == smart.VerdictIgnore && (len(nodes) != 1 || nodes[0] != spare) {
			t.Fatal("cross-host redirect cleared avoidance")
		}
		if tc.action == smart.VerdictReachable && len(nodes) != 2 {
			t.Fatal("real success did not recover")
		}
	}
}

func TestSmartResponseRestoresUsableCandidateForBothProtocols(t *testing.T) {
	live := &udpErrorProxy{stubProxy: &stubProxy{name: "live"}}
	dead := &recoveryHealthProxy{Proxy: &stubProxy{name: "dead"}}
	spare := &udpErrorProxy{stubProxy: &stubProxy{name: "spare"}}
	s := newResponseSmart(t, live, dead, spare)
	host := "recovery.example"
	for _, network := range []C.NetWork{C.TCP, C.UDP} {
		meta := &C.Metadata{Host: host, NetWork: network}
		s.store.UpdateHostStatus(s.Name(), s.configName, host, meta, live.Name(),
			s.maxFailedTimes, s.maxFailedTimes, true, true, smart.HostStatusStalled, time.Minute)
		if got := s.responseCandidates(meta, []C.Proxy{live, spare}, true); len(got) != 1 || got[0] != spare {
			t.Fatalf("%v did not apply the transport exclusion", network)
		}
		got := s.responseCandidates(meta, []C.Proxy{dead, live}, true)
		if len(got) != 2 || got[1] != live {
			t.Fatalf("%v did not restore the only healthy candidate", network)
		}
	}
}

func TestSmartDomainSubtreeAvoidanceAdmission(t *testing.T) {
	bad, good := newResponseProxy("A", 403), newResponseProxy("B", 200)
	s := newResponseSmart(t, bad, good)
	now := time.Now()
	failure := smart.ClassifyResponse(403, nil, []byte("not available in your region"), now)
	success := smart.ClassifyResponse(200, nil, nil, now)
	for _, host := range []string{"img.example.com", "api.example.com"} {
		meta := &C.Metadata{Host: host}
		s.applyNodeAnswer(meta, bad, failure)
		s.applyNodeAnswer(meta, good, success)
	}
	meta := &C.Metadata{Host: "www.example.com"}
	proxies := []C.Proxy{bad, good}
	if candidates := s.responseCandidates(meta, proxies, true); len(candidates) != 1 || candidates[0] != good {
		t.Fatalf("root-wide avoidance not applied: %v", candidates)
	}
	s.applyNodeAnswer(meta, bad, success)
	if candidates := s.responseCandidates(meta, proxies, true); len(candidates) != 2 {
		t.Fatalf("successful host did not recover: %v", candidates)
	}
	other := &C.Metadata{Host: "mail.example.com"}
	if candidates := s.responseCandidates(other, proxies, true); len(candidates) != 1 || candidates[0] != good {
		t.Fatalf("exact recovery reopened siblings: %v", candidates)
	}
}

func TestSmartPinnedHTTPSProbeUsesDialIPAndOriginalTLSName(t *testing.T) {
	seen := make(chan [2]string, 1)
	server := httptest.NewTLSServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		seen <- [2]string{r.Host, r.TLS.ServerName}
		w.WriteHeader(200)
	}))
	defer server.Close()
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := ca.AddCertificate(string(cert)); err != nil {
		t.Fatal(err)
	}
	defer ca.ResetCertificate()
	addr := netip.MustParseAddrPort(strings.TrimPrefix(server.URL, "https://"))
	host := server.Certificate().DNSNames[0]
	m := (&C.Metadata{
		Host: host, DstPort: addr.Port(), DstIP: addr.Addr(), DNSMode: C.DNSHosts,
	}).Pure()
	target := smart.ResponseTarget(m)
	if target.PinnedIP != addr.Addr() || smart.ResponseTargetFromRecord(target.Record()) != target {
		t.Fatalf("scheduled recovery lost its target: %+v", target)
	}
	eligible := *m
	eligible.DstPort = 443
	if !smart.ResponseProbeEligible(&eligible, 0, false) {
		t.Fatal("pinned HTTPS connection cannot trigger recovery")
	}
	proxy := adapter.NewProxy(outbound.NewDirect())
	s := newResponseSmart(t, proxy)
	if verdict := s.probeVerdict(proxy, target); !verdict.ControlSuccess {
		t.Fatalf("pinned origin could not be probed: %+v", verdict)
	}
	if got := <-seen; got != [2]string{target.Authority, host} {
		t.Fatalf("HTTP Host or TLS SNI changed: %v", got)
	}
}
