package outboundgroup

import (
	"io"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

func TestSmartLiveStreamingIdleDoesNotDiluteSpeed(t *testing.T) {
	var rates []float64
	c := &smartLiveConn{feedback: func(v float64) { rates = append(rates, v) }}
	now := time.Unix(1, 0)
	// A short segment, a minute idle, then an identical segment.
	for _, offset := range []time.Duration{0, time.Minute} {
		c.observe(16*1024, true, now.Add(offset))
		c.observe(16*1024, true, now.Add(offset+50*time.Millisecond))
		c.observe(16*1024, true, now.Add(offset+100*time.Millisecond))
	}
	if len(rates) != 2 || rates[0] != 327680 || rates[1] != rates[0] {
		t.Fatalf("idle diluted or inflated segment rates: %v", rates)
	}
	c.stop()
	c.observe(1024*1024, true, now.Add(2*time.Minute))
	if len(rates) != 2 {
		t.Fatal("close published an idle tail or accepted late feedback")
	}
}

func TestSmartLiveInteractiveTrafficIsUnknown(t *testing.T) {
	c := &smartLiveConn{feedback: func(float64) { t.Fatal("tiny/idle traffic became a speed sample") }}
	now := time.Unix(1, 0)
	// Frequent tiny messages cannot accumulate indefinitely into a sample.
	for i := 0; i < 1000; i++ {
		c.observe(128, true, now.Add(time.Duration(i)*100*time.Millisecond))
	}
	// Large isolated bursts have no known transfer duration either.
	for i := 0; i < 100; i++ {
		c.observe(64*1024, true, now.Add(2*time.Minute+time.Duration(i)*time.Second))
	}
}

func TestSmartLiveDirectionsAndWindowBoundaries(t *testing.T) {
	var rates []float64
	c := &smartLiveConn{feedback: func(v float64) { rates = append(rates, v) }}
	now := time.Unix(1, 0)
	c.observe(64*1024, true, now)
	c.observe(64*1024, true, now) // no instantaneous rate
	c.observe(128, false, now.Add(50*time.Millisecond))
	c.observe(32*1024, true, now.Add(100*time.Millisecond))
	if len(rates) != 1 || math.Abs(rates[0]-983040) > 1 {
		t.Fatalf("bad active download sample: %v", rates)
	}
	// The chunk that resumes after idle anchors, rather than inflates, rate.
	c.observe(1024*1024, true, now.Add(time.Second))
	c.observe(32*1024, true, now.Add(time.Second+100*time.Millisecond))
	if len(rates) != 2 || rates[1] != 327680 {
		t.Fatalf("resumed chunk was measured over unknown time: %v", rates)
	}
	// The upload stream needs its own warmup/window.
	c.observe(16*1024, false, now.Add(2*time.Second))
	c.observe(32*1024, false, now.Add(2*time.Second+100*time.Millisecond))
	if len(rates) != 3 || rates[2] != 327680 {
		t.Fatalf("upload and download windows interfered: %v", rates)
	}
}

type smartLiveTestConn struct {
	businessExplorationHeadroomConn
}

func (c *smartLiveTestConn) Read(p []byte) (int, error) {
	return len(p), io.EOF // successful bytes must count even alongside EOF
}
func (c *smartLiveTestConn) ReadBuffer(b *buf.Buffer) error {
	_, err := b.Write(make([]byte, 32*1024))
	return err
}
func (c *smartLiveTestConn) WriteBuffer(b *buf.Buffer) error {
	b.Release()
	return nil
}

func TestSmartLiveFeedbackBeforeCloseAndRelayPreservation(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		for _, rate := range []float64{1, math.SmallestNonzeroFloat64} {
			rt := smart.NewRouteTable(10)
			s := &Smart{routeTable: rt, sampleRate: rate}
			metadata := &C.Metadata{Host: "live.example.com"}
			rt.UpdateLatency(routeKey(metadata), routeDomain(metadata), "proxy", 100)
			conn := s.wrapTCPConn(&smartLiveTestConn{}, &stubProxy{name: "proxy"}, metadata, 100)
			live, exists := N.FindUpstream[*smartLiveConn](conn, nil)
			if exists != (rate == 1) {
				t.Fatalf("sampling bypass lost: rate=%v live=%v", rate, exists)
			}
			if exists {
				past := time.Now().Add(-150 * time.Millisecond)
				live.download = smartTransferWindow{warmup: smartLiveWarmupBytes, start: past, last: past}
				live.upload = live.download
				if N.UnwrapReader(conn) != live || N.UnwrapWriter(conn) != live {
					t.Fatal("relay bypasses live observation")
				}
			}
			if N.CalculateFrontHeadroom(conn) != 18 {
				t.Fatal("lost protocol encryption headroom")
			}
			if buffered {
				b := buf.NewSize(64 * 1024)
				_ = conn.ReadBuffer(b)
				_ = conn.WriteBuffer(b)
			} else {
				p := make([]byte, 32*1024)
				_, _ = conn.Read(p)
				_, _ = conn.Write(p)
			}
			before := rt.Snapshot("test").Rows[0].Domains[0].Proxies["proxy"].Attributes.Speed
			if (before > 0) != exists {
				t.Fatalf("speed unavailable before close: sampled=%v speed=%v", exists, before)
			}
			_ = conn.Close()
			after := rt.Snapshot("test").Rows[0].Domains[0].Proxies["proxy"].Attributes.Speed
			if after != before {
				t.Fatalf("close replayed speed: before=%v after=%v", before, after)
			}
		}
	}
}

func TestSmartLiveConcurrentCloseAndFeedback(t *testing.T) {
	seen := make(chan struct{})
	var once sync.Once
	c := &smartLiveConn{feedback: func(float64) { once.Do(func() { close(seen) }) }}
	var wg sync.WaitGroup
	for _, download := range []bool{true, false} {
		wg.Add(1)
		go func(download bool) {
			defer wg.Done()
			now := time.Now()
			for i := 0; i < 1000; i++ {
				c.observe(32*1024, download, now.Add(time.Duration(i)*100*time.Millisecond))
			}
		}(download)
	}
	<-seen
	c.stop()
	wg.Wait()
}
