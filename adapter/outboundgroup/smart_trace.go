package outboundgroup

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"
)

const smartTraceInterval = 5 * time.Minute

// Counts are events in this window, not cohorts of connections: a dial can
// start in one window and produce a first read or close in a later window.
// Business DialContext retries count separately; internal racing dials do not.
type smartTraceSummary struct {
	connections, failures, avoid, doubt uint64
	ttfbMS, speedBPS                    []int64
}

type smartTraceWindow struct {
	mu   sync.Mutex
	data smartTraceSummary
}

func (w *smartTraceWindow) update(fn func(*smartTraceSummary)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	fn(&w.data)
}

// Detach samples before sorting so reporting never sorts under the writer lock.
func (w *smartTraceWindow) take() smartTraceSummary {
	w.mu.Lock()
	defer w.mu.Unlock()
	data := w.data
	w.data = smartTraceSummary{}
	return data
}

// Use exact nearest-rank percentiles; unknown values are never added as zeros.
func smartTracePercentiles(samples []int64, divisor float64, unit string) string {
	if len(samples) == 0 {
		return "N/A/N/A/N/A" + unit
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	value := func(percent int) float64 {
		rank := len(samples)/100*percent + (len(samples)%100*percent+99)/100
		return float64(samples[rank-1]) / divisor
	}
	return fmt.Sprintf("%.0f/%.0f/%.0f%s", value(50), value(90), value(99), unit)
}

func (s *Smart) logTraceSummary() {
	data := s.trace.take()
	log.Debugln("[SmartTrace] summary group=%q window=5m protocol=tcp connections=%d failed=%d avoid=%d doubt=%d ttfb_p50/p90/p99=%s ttfb_samples=%d speed_p50/p90/p99=%s speed_samples=%d",
		s.Name(), data.connections, data.failures, data.avoid, data.doubt,
		smartTracePercentiles(data.ttfbMS, 1, "ms"), len(data.ttfbMS),
		smartTracePercentiles(data.speedBPS, 1000, " KB/s"), len(data.speedBPS))
}
