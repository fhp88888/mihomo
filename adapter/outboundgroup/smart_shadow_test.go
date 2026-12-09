package outboundgroup

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/provider"
	"github.com/metacubex/mihomo/component/dialer"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

// captureClientHello returns the first record a real TLS client writes.
func captureClientHello(t *testing.T) []byte {
	t.Helper()
	client, server := net.Pipe()
	defer server.Close()
	go func() {
		_ = tls.Client(client, &tls.Config{ServerName: "www.example.test", InsecureSkipVerify: true}).Handshake()
		client.Close()
	}()
	head := make([]byte, 5)
	if _, err := io.ReadFull(server, head); err != nil {
		t.Fatal(err)
	}
	body := make([]byte, int(head[3])<<8|int(head[4]))
	if _, err := io.ReadFull(server, body); err != nil {
		t.Fatal(err)
	}
	return append(head, body...)
}

// withEarlyData appends an empty early_data extension and fixes the lengths.
func withEarlyData(hello []byte) []byte {
	b := append(append([]byte(nil), hello...), 0, 42, 0, 0)
	add := func(at, size int) {
		n := 0
		for i := 0; i < size; i++ {
			n = n<<8 | int(b[at+i])
		}
		n += 4
		for i := size - 1; i >= 0; i-- {
			b[at+i] = byte(n)
			n >>= 8
		}
	}
	add(3, 2) // record length
	add(6, 3) // handshake length
	// extensions length: walk to it
	p := 9 + 2 + 32
	p += 1 + int(b[p])
	p += 2 + (int(b[p])<<8 | int(b[p+1]))
	p += 1 + int(b[p])
	add(p, 2)
	return b
}

func TestReplaySafeClientHello(t *testing.T) {
	hello := captureClientHello(t)
	if !replaySafeClientHello(hello) {
		t.Fatal("a plain ClientHello must be accepted")
	}
	cases := map[string][]byte{
		"0-RTT early_data":   withEarlyData(hello),
		"trailing record":    append(append([]byte(nil), hello...), 0x17, 3, 3, 0, 1, 0),
		"truncated":          hello[:len(hello)-1],
		"plain HTTP request": []byte("GET / HTTP/1.1\r\nHost: www.example.test\r\n\r\n"),
		"server handshake":   {0x16, 3, 3, 0, 4, 2, 0, 0, 0},
	}
	for name, b := range cases {
		if replaySafeClientHello(b) {
			t.Errorf("%s accepted", name)
		}
	}
}

// helloServerConn answers a copied ClientHello with a handshake record.
type helloServerConn struct {
	stubConn
	mu      sync.Mutex
	written []byte
	delay   time.Duration
	answer  byte
}

func (c *helloServerConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	c.written = append(c.written, b...)
	c.mu.Unlock()
	return len(b), nil
}

func (c *helloServerConn) Read(b []byte) (int, error) {
	time.Sleep(c.delay)
	b[0] = c.answer
	return 1, nil
}

func shadowTestSmart(t *testing.T, ps ...C.Proxy) *Smart {
	t.Helper()
	hc := provider.NewHealthCheck(ps, "test", 1000, 0, false, nil)
	pd, err := provider.NewCompatibleProvider("shadow", ps, hc)
	if err != nil {
		t.Fatal(err)
	}
	s := businessExplorationTestSmart()
	s.GroupBase = NewGroupBase(GroupBaseOption{Name: "shadow", Type: C.Smart, Providers: []P.ProxyProvider{pd}})
	t.Cleanup(func() { s.raceCoordinator.Close(); pd.Close() })
	return s
}

func TestShadowProbeRecordsFirstReadWithoutBusinessTraffic(t *testing.T) {
	hello := captureClientHello(t)
	conns := map[string]*helloServerConn{}
	var mu sync.Mutex
	mk := func(name string, delay uint16, answer byte) *stubProxy {
		return &stubProxy{name: name, delay: delay, dial: func(context.Context, *C.Metadata) (C.Conn, error) {
			c := &helloServerConn{delay: 20 * time.Millisecond, answer: answer}
			mu.Lock()
			conns[name] = c
			mu.Unlock()
			return c, nil
		}}
	}
	serving, near, alert, far := mk("serving", 10, 0x16), mk("near", 20, 0x16), mk("alert", 25, 0x15), mk("far", 30, 0x16)
	s := shadowTestSmart(t, serving, near, alert, far)
	m := &C.Metadata{Host: "www.example.test", DstPort: 443, NetWork: C.TCP}
	key, domain := routeKey(m), routeDomain(m)
	s.planBusinessExploration(key, domain, []C.Proxy{serving, near, alert, far})

	s.startShadowProbes(m, key, domain, "serving", hello)
	s.responseWG.Wait()

	if _, ok := conns["serving"]; ok {
		t.Fatal("the serving node was probed")
	}
	if _, ok := conns["far"]; ok {
		t.Fatal("more than smartShadowPerConn candidates were probed")
	}
	if got := string(conns["near"].written); got != string(hello) {
		t.Fatal("probe did not send exactly the client's ClientHello")
	}
	if !s.routeTable.ProxyHasTTFBSample(key, domain, "near") {
		t.Fatal("handshake answer was not recorded as a first-read sample")
	}
	if s.routeTable.ProxyHasTTFBSample(key, domain, "alert") {
		t.Fatal("a TLS alert was recorded as a first-read sample")
	}
	if s.shadowInflight != 0 {
		t.Fatalf("inflight leak: %d", s.shadowInflight)
	}

	// The same nodes are not probed again within smartShadowRetry; the next
	// unmeasured node is.
	delete(conns, "near")
	delete(conns, "alert")
	s.startShadowProbes(m, key, domain, "serving", hello)
	s.responseWG.Wait()
	if _, ok := conns["near"]; ok {
		t.Fatal("measured node probed again")
	}
	if _, ok := conns["alert"]; ok {
		t.Fatal("node retried within smartShadowRetry")
	}
	if _, ok := conns["far"]; !ok {
		t.Fatal("next unmeasured node was not probed")
	}
}

func TestShadowRouteSkipsColdTrials(t *testing.T) {
	ps := []C.Proxy{&stubProxy{name: "a", delay: 20}, &stubProxy{name: "b", delay: 25}}
	for _, sawHello := range []bool{false, true} {
		s := shadowTestSmart(t, ps...)
		m := &C.Metadata{Host: "www.example.test", DstPort: 443, NetWork: C.TCP}
		key, domain := routeKey(m), routeDomain(m)
		cold := 0
		for i := 0; i < 4; i++ {
			d := s.planBusinessExploration(key, domain, ps)
			if i == 0 && sawHello {
				// The first connection's ClientHello marks the route as TLS.
				s.startShadowProbes(m, key, domain, "a", captureClientHello(t))
				s.responseWG.Wait()
			}
			if d.phase == "cold" {
				cold++
			}
			for _, p := range []C.Proxy{d.initial, d.challenger} {
				if p != nil {
					s.explorationRelease(d.state, p.Name())()
				}
			}
			s.routeTable.SetBestProxyAndTCPProbed(key, domain, "a")
		}
		if sawHello && cold != 0 {
			t.Fatalf("TLS route ran %d cold business trials", cold)
		}
		if !sawHello && cold == 0 {
			t.Fatal("fixture must run cold trials without a ClientHello")
		}
	}
}

func TestShadowStopsAfterClose(t *testing.T) {
	dialed := false
	p := &stubProxy{name: "x", delay: 20, dial: func(context.Context, *C.Metadata) (C.Conn, error) { dialed = true; return &stubConn{}, nil }}
	s := shadowTestSmart(t, p)
	m := &C.Metadata{Host: "www.example.test", DstPort: 443, NetWork: C.TCP}
	s.planBusinessExploration(routeKey(m), routeDomain(m), []C.Proxy{p})
	s.responseClosed = true
	s.startShadowProbes(m, routeKey(m), routeDomain(m), "serving", captureClientHello(t))
	s.responseWG.Wait()
	if dialed {
		t.Fatal("probe started after Close")
	}
}

// A probe-measured challenger has no speed sample. The incumbent's one-sided
// speed bonus must not keep it from leading when its first read clears the margin.
func TestRouteOrderLetsFirstReadOnlyChallengerLead(t *testing.T) {
	s, rt, pc := newBestRaceSmart()
	defer pc.Close()
	a, b := &stubProxy{name: "a", delay: 20}, &stubProxy{name: "b", delay: 30}
	key, domain := "k", "d.example"
	rt.SetBestProxyAndTCPProbed(key, domain, "a")
	rt.UpdateTTFB(key, domain, "a", 400)
	rt.UpdateSpeed(key, domain, "a", 8*1024*1024)
	rt.UpdateTTFB(key, domain, "b", 150)

	ordered, incumbent := s.routeOrder(key, domain, []C.Proxy{a, b})
	if incumbent != "a" || ordered[0].Name() != "b" || len(ordered) != 2 {
		t.Fatalf("faster first-read challenger did not lead: %v incumbent=%q", namesOf(ordered), incumbent)
	}
}

// A dial that reuses an idle multiplexed session (AnyTLS, smux) returns at
// once without a TCP connect; it says nothing about the path to the node and
// must not enter the latency estimate. A dial that opens a new TCP connection
// through the dialer still does.
func TestDialLatencyRecordedOnlyForNewTCPConnections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	reused := &stubProxy{name: "reused", dial: func(context.Context, *C.Metadata) (C.Conn, error) { return &stubConn{}, nil }}
	fresh := &stubProxy{name: "fresh"}
	fresh.dial = func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		c, err := dialer.DialContext(ctx, "tcp", ln.Addr().String())
		if err != nil {
			return nil, err
		}
		return outbound.NewConn(c, fresh), nil
	}
	s := shadowTestSmart(t, reused, fresh)
	rt := s.routeTable
	m := &C.Metadata{Host: "www.example.test", DstPort: 8080, NetWork: C.TCP}
	key, domain := routeKey(m), routeDomain(m)
	for _, p := range []C.Proxy{reused, fresh} {
		conn, err := s.dialBusinessRoute(context.Background(), m, key, domain, p, "", false)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
	}
	if _, a := routeAttrs(t, rt, key, domain, "reused"); a.Latency != 0 {
		t.Fatalf("reused session recorded latency %dms", a.Latency)
	}
	if _, a := routeAttrs(t, rt, key, domain, "fresh"); a.Latency == 0 {
		t.Fatal("a new TCP connection recorded no latency")
	}
}
