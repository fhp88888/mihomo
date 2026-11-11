package outboundgroup

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

func TestSmartTracePercentiles(t *testing.T) {
	values := make([]int64, 100)
	for i := range values {
		values[i] = int64(100 - i)
	}
	if got := smartTracePercentiles(values, 1, "ms"); got != "50/90/99ms" {
		t.Fatal(got)
	}
	if got := smartTracePercentiles(nil, 1, "ms"); got != "N/A/N/A/N/Ams" {
		t.Fatal(got)
	}
	if got := smartTracePercentiles([]int64{125000}, 1000, " KB/s"); got != "125/125/125 KB/s" {
		t.Fatal(got)
	}
}

func TestSmartTraceWindowConcurrentRotation(t *testing.T) {
	var window smartTraceWindow
	var wg sync.WaitGroup
	const workers, events = 8, 1000
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < events; j++ {
				window.update(func(data *smartTraceSummary) {
					data.connections++
					data.ttfbMS = append(data.ttfbMS, 100)
				})
			}
		}()
	}
	first := window.take()
	wg.Wait()
	second := window.take()
	if first.connections+second.connections != workers*events || len(first.ttfbMS)+len(second.ttfbMS) != workers*events {
		t.Fatal("window rotation lost or duplicated events")
	}
	window.update(func(data *smartTraceSummary) { data.ttfbMS = append(data.ttfbMS, 999) })
	for _, sample := range second.ttfbMS {
		if sample != 100 {
			t.Fatal("new window modified detached samples")
		}
	}
}

func TestSmartTraceDialAndAvoidEvents(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		failed uint64
	}{
		{"failed", errors.New("dial failed"), 1},
		{"cancelled", context.Canceled, 0},
		{"success", nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &stubProxy{name: "p", dial: func(context.Context, *C.Metadata) (C.Conn, error) {
				if tc.err != nil {
					return nil, tc.err
				}
				return &closeSpeedTestConn{}, nil
			}}
			s := newResponseSmart(t, p)
			s.selected = "p"
			conn, err := s.DialContext(context.Background(), &C.Metadata{Host: "trace.example.com"})
			if !errors.Is(err, tc.err) {
				t.Fatal(err)
			}
			if conn != nil {
				_ = conn.Close()
			}
			data := s.trace.take()
			if data.connections != 1 || data.failures != tc.failed {
				t.Fatalf("connections=%d failed=%d", data.connections, data.failures)
			}
		})
	}
	proxy := &stubProxy{name: "p"}
	s := newResponseSmart(t, proxy)
	m := &C.Metadata{Host: "trace.example.com", SmartTarget: "trace.example.com", WildcardTarget: "trace.example.com"}
	s.applyNodeAnswer(m, proxy, smart.Verdict{Action: smart.VerdictRecord, TTL: time.Minute})
	if data := s.trace.take(); data.avoid != 1 {
		t.Fatalf("avoid=%d", data.avoid)
	}
}
