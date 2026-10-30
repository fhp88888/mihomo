package outboundgroup

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/buf"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

type firstReadResult struct {
	n   int
	err error
}

type firstReadResultConn struct {
	stubConn
	results []firstReadResult
}

func (c *firstReadResultConn) next() firstReadResult {
	result := c.results[0]
	if len(c.results) > 1 {
		c.results = c.results[1:]
	}
	return result
}

func (c *firstReadResultConn) Read(p []byte) (int, error) {
	r := c.next()
	return copy(p, make([]byte, r.n)), r.err
}

func (c *firstReadResultConn) ReadBuffer(b *buf.Buffer) error {
	r := c.next()
	_, _ = b.Write(make([]byte, r.n))
	return r.err
}

func TestSmartFirstReadClassifiesDataFailuresAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		n       int
		err     error
		penalty float64
	}{
		{name: "data", n: 1},
		{name: "data with EOF", n: 1, err: io.EOF},
		{name: "data with reset", n: 1, err: syscall.ECONNRESET},
		{name: "empty EOF", err: io.EOF, penalty: 0.8},
		{name: "empty reset", err: fmt.Errorf("read: %w", syscall.ECONNRESET), penalty: 0.4},
		{name: "deadline", err: context.DeadlineExceeded, penalty: 0.8},
		{name: "socket timeout", err: &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}, penalty: 0.8},
		{name: "user cancellation", err: fmt.Errorf("read: %w", context.Canceled)},
		{name: "local closure", err: net.ErrClosed},
	} {
		for _, buffered := range []bool{false, true} {
			for _, sampled := range []bool{false, true} {
				for _, history := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/buffer=%t/sampled=%t/history=%t", tc.name, buffered, sampled, history), func(t *testing.T) {
						rt := smart.NewRouteTable(10)
						rate := math.SmallestNonzeroFloat64
						if sampled {
							rate = 1
						}
						s := &Smart{routeTable: rt, sampleRate: rate}
						m := &C.Metadata{Host: "first.example.com"}
						key, domain := routeKey(m), routeDomain(m)
						rt.UpdateLatency(key, domain, "p", 40)
						if history {
							rt.UpdateTTFB(key, domain, "p", 200)
						}
						conn := s.wrapTCPConn(&firstReadResultConn{results: []firstReadResult{{tc.n, tc.err}}}, &stubProxy{name: "p"}, m, 40)
						if buffered {
							b := buf.NewSize(64)
							defer b.Release()
							_, _ = b.Write([]byte("existing")) // Only newly read bytes count.
							_ = conn.ReadBuffer(b)
						} else {
							_, _ = conn.Read(make([]byte, 64))
						}
						if got := rt.ProxyFailedCount(key, domain, "p"); got != 0 {
							t.Fatalf("unconfirmed penalty=%v", got)
						}
						s.confirmFailures("witness")
						if got := rt.ProxyFailedCount(key, domain, "p"); math.Abs(got-tc.penalty) > 1e-9 {
							t.Fatalf("penalty before close=%v, want %v", got, tc.penalty)
						}
						_ = conn.Close()
						_ = conn.Close()
						trace := s.trace.take()
						wantFailures, wantTTFB := uint64(0), 0
						if tc.penalty > 0 {
							wantFailures = 1
						}
						if tc.n > 0 {
							wantTTFB = 1
						}
						if trace.failures != wantFailures || len(trace.ttfbMS) != wantTTFB {
							t.Fatalf("summary failures=%d TTFB samples=%d", trace.failures, len(trace.ttfbMS))
						}
						if got := rt.ProxyFailedCount(key, domain, "p"); math.Abs(got-tc.penalty) > 1e-9 {
							t.Fatalf("close double-counted penalty: %v", got)
						}
						attrs := rt.Snapshot("test").Rows[0].Domains[0].Proxies["p"].Attributes
						if tc.n > 0 && sampled {
							if attrs.TTFB <= 0 || history && attrs.TTFB >= 200 {
								t.Fatalf("delivered bytes not sampled: %+v", attrs)
							}
						} else {
							want := int64(0)
							if history {
								want = 200
							}
							if attrs.TTFB != want || attrs.Jitter != 0 {
								t.Fatalf("non-sample changed TTFB/jitter: %+v", attrs)
							}
						}
					})
				}
			}
		}
	}
}

func TestSmartFirstReadSkipsEmptyNonterminalReads(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		rt := smart.NewRouteTable(10)
		s := &Smart{routeTable: rt, sampleRate: 1}
		m := &C.Metadata{Host: "empty.example.com"}
		key, domain := routeKey(m), routeDomain(m)
		rt.UpdateLatency(key, domain, "p", 40)
		conn := s.wrapTCPConn(&firstReadResultConn{results: []firstReadResult{{}, {1, nil}}}, &stubProxy{name: "p"}, m, 40)
		read := func() {
			if buffered {
				b := buf.NewSize(64)
				defer b.Release()
				_ = conn.ReadBuffer(b)
			} else {
				_, _ = conn.Read(make([]byte, 64))
			}
		}
		read()
		if rt.ProxyHasTTFBSample(key, domain, "p") || rt.ProxyFailedCount(key, domain, "p") != 0 {
			t.Fatal("empty nil-error read was treated as an outcome")
		}
		read()
		if !rt.ProxyHasTTFBSample(key, domain, "p") {
			t.Fatal("empty read consumed the first-byte callback")
		}
		_ = conn.Close()
	}
}

type closeInterruptedReadConn struct {
	stubConn
	started chan struct{}
	closed  chan struct{}
}

func (c *closeInterruptedReadConn) Read([]byte) (int, error) {
	close(c.started)
	<-c.closed
	return 0, syscall.ECONNRESET // Some transports report resets for local closes.
}

func (c *closeInterruptedReadConn) Close() error { close(c.closed); return nil }

func TestSmartFirstReadIgnoresLocalCloseAndGroupShutdown(t *testing.T) {
	for _, groupShutdown := range []bool{false, true} {
		rt := smart.NewRouteTable(10)
		ctx, cancel := context.WithCancel(context.Background())
		s := &Smart{routeTable: rt, sampleRate: 1, ctx: ctx}
		m := &C.Metadata{Host: "closing.example.com"}
		key, domain := routeKey(m), routeDomain(m)
		rt.UpdateLatency(key, domain, "p", 40)
		raw := &closeInterruptedReadConn{started: make(chan struct{}), closed: make(chan struct{})}
		conn := s.wrapTCPConn(raw, &stubProxy{name: "p"}, m, 40)
		done := make(chan struct{})
		go func() { _, _ = conn.Read(make([]byte, 1)); close(done) }()
		<-raw.started
		if groupShutdown {
			cancel()
			_ = raw.Close() // Model a transport interrupted by configuration shutdown.
		} else {
			_ = conn.Close()
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("read did not finish after close")
		}
		cancel()
		if rt.ProxyFailedCount(key, domain, "p") != 0 || rt.ProxyHasTTFBSample(key, domain, "p") {
			t.Fatal("local lifecycle event altered node feedback")
		}
	}
}
