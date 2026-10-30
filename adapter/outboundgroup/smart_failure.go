package outboundgroup

import (
	"math"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"
)

const smartFailureConfirmationWindow = 3 * time.Second
const smartMaxPendingFailures = 256

type smartPendingFailure struct {
	key, domain, proxy string
	udp                bool
	penalty            float64
	at                 time.Time
}

// Per-group, bounded, runtime-only evidence. No timer or background probes.
// A new TCP connection by a different node confirms pending failures.
// Success before failure never counts; repeated failures do not extend the lease.
type smartFailureTracker struct {
	mu      sync.Mutex
	pending []smartPendingFailure
}

func (f *smartFailureTracker) prune(now time.Time) {
	kept := f.pending[:0]
	for _, item := range f.pending {
		if age := now.Sub(item.at); age >= 0 && age < smartFailureConfirmationWindow {
			kept = append(kept, item)
		}
	}
	for i := len(kept); i < len(f.pending); i++ {
		f.pending[i] = smartPendingFailure{}
	}
	f.pending = kept
}

func (s *Smart) deferFailure(key, domain, proxy string, udp bool, penalty float64) {
	if s.ctx != nil && s.ctx.Err() != nil {
		return
	}
	s.pendingFailureAt(smartPendingFailure{key: key, domain: domain, proxy: proxy, udp: udp, penalty: penalty}, time.Now())
}

func (s *Smart) pendingFailureAt(item smartPendingFailure, now time.Time) {
	f := &s.failureTracker
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prune(now)
	for i := range f.pending {
		old := &f.pending[i]
		if old.key == item.key && old.domain == item.domain && old.proxy == item.proxy && old.udp == item.udp {
			old.penalty = math.Max(old.penalty, item.penalty)
			return
		}
	}
	if len(f.pending) == smartMaxPendingFailures {
		copy(f.pending, f.pending[1:])
		f.pending = f.pending[:len(f.pending)-1]
	}
	item.at = now
	f.pending = append(f.pending, item)
	log.Debugln("[SmartFailure] pending target=%s proxy=%s udp=%t penalty=%.1f", item.domain, item.proxy, item.udp, item.penalty)
}

func (s *Smart) confirmFailures(proxy string) {
	s.confirmFailuresAt(proxy, time.Now())
}

func (s *Smart) confirmFailuresAt(proxy string, now time.Time) {
	f := &s.failureTracker
	f.mu.Lock()
	defer f.mu.Unlock()
	if s.ctx != nil && s.ctx.Err() != nil {
		f.pending = nil
		return
	}
	f.prune(now)
	kept := f.pending[:0]
	for _, item := range f.pending {
		if !now.After(item.at) {
			kept = append(kept, item)
			continue
		}
		if item.proxy == proxy {
			// Recovery of the failed node retires its own pending evidence.
			continue
		}
		if item.udp {
			s.routeTable.MarkUDPFailed(item.key, item.proxy, item.domain, item.penalty)
		} else {
			s.routeTable.MarkFailed(item.key, item.proxy, item.domain, item.penalty)
		}
		log.Debugln("[SmartFailure] confirmed target=%s proxy=%s witness=%s udp=%t penalty=%.1f", item.domain, item.proxy, proxy, item.udp, item.penalty)
	}
	for i := len(kept); i < len(f.pending); i++ {
		f.pending[i] = smartPendingFailure{}
	}
	f.pending = kept
}
