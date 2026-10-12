package outboundgroup

import (
	"math"
	"sort"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const priorEvidenceAge = 10 * time.Minute

type priorError struct {
	domain, family string
	abs            float64
	at             time.Time
}

type smartPriorModel struct {
	mu     sync.Mutex
	errors map[string][]priorError
}

func (m *smartPriorModel) record(domain, proxy string, predicted, actual float64, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.errors == nil {
		m.errors = make(map[string][]priorError)
	}
	context := smart.RouteFamily(domain) + "\x00" + proxy
	if _, ok := m.errors[context]; !ok && len(m.errors) >= 128 {
		return
	}
	items := m.errors[context][:0]
	for _, e := range m.errors[context] {
		if e.domain != domain && now.Sub(e.at) <= priorEvidenceAge {
			items = append(items, e)
		}
	}
	items = append(items, priorError{domain, smart.RouteFamily(domain), math.Abs(actual - predicted), now})
	if len(items) > 128 {
		items = items[len(items)-128:]
	}
	m.errors[context] = items
	log.Debugln("[SmartPrior] validation target=%s proxy=%s predicted=%.0fms actual=%.0fms error=%.0fms accepted=true", domain, proxy, predicted, actual, math.Abs(actual-predicted))
}

// Groups errors by site and proxy, never borrowing another site's errors. Each hostname has
// one vote across ASN rows; destination outcomes cannot validate its own trial.
// The percentile is an empirical guard, not a calibrated coverage interval.
func (m *smartPriorModel) errorBudget(domain, proxy string, now time.Time) (float64, int, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	values := []float64{}
	context := smart.RouteFamily(domain) + "\x00" + proxy
	for _, e := range m.errors[context] {
		if e.domain == domain || now.Sub(e.at) > priorEvidenceAge {
			continue
		}
		values = append(values, e.abs)
	}
	if len(values) < 6 {
		return 0, len(values), false
	}
	sort.Float64s(values)
	p90 := values[int(math.Ceil(.9*float64(len(values))))-1]
	return math.Max(15, p90), len(values), true
}

func (s *Smart) orderByReliablePrior(st *businessExplorationState, key, domain, best string, ps []C.Proxy, enabled bool, now time.Time) C.Proxy {
	fallback := ps[0]
	winner := fallback
	bestPrior, bestOK := s.routeTable.FreshCurrentTTFBPrior(key, domain, best, now.Add(-priorEvidenceAge))
	contextOK := bestOK && s.priorContextMatches(key, domain, best, now)
	bestGain := 0.0
	reliable := 0
	for _, p := range ps {
		prior, priorOK := s.routeTable.FreshSimilarTTFBPrior(key, domain, p.Name(), now.Add(-priorEvidenceAge))
		budget, n, calibrated := s.priorModel.errorBudget(domain, p.Name(), now)
		gain := 0.0
		if contextOK && priorOK && calibrated {
			budget = math.Max(budget, prior.StdDev)
			gain = bestPrior.Mean - math.Max(10, bestPrior.StdDev) - prior.Mean - budget
			if gain > smartPromotionMinGainMs {
				reliable++
				if gain > bestGain {
					bestGain = gain
					winner = p
				}
			}
		}
		log.Debugln("[SmartPrior] candidate target=%s call=%d proxy=%s source_cells=%d validation_domains=%d calibrated=%t context_ok=%t error_budget=%.0fms guarded_gain=%.0fms", domain, st.calls, p.Name(), prior.Samples, n, calibrated, contextOK, budget, gain)
	}
	predicted := winner.Name()
	if !enabled {
		winner = fallback
	}
	log.Debugln("[SmartPrior] order target=%s call=%d enabled=%t fallback=%s predicted=%s selected=%s adjusted=%t reliable=%d", domain, st.calls, enabled, fallback.Name(), predicted, winner.Name(), winner.Name() != fallback.Name(), reliable)
	return winner
}

// At first visit only the incumbent anchor may be observed. Agreement there
// does not prove that every other node transfers; later common-node signatures
// in the related prior provide additional correction.
func (s *Smart) priorContextMatches(key, domain, best string, now time.Time) bool {
	own, ownOK := s.routeTable.FreshCurrentTTFBPrior(key, domain, best, now.Add(-priorEvidenceAge))
	peer, peerOK := s.routeTable.FreshSimilarTTFBPrior(key, domain, best, now.Add(-priorEvidenceAge))
	return ownOK && peerOK && math.Abs(own.Mean-peer.Mean) <= math.Max(80, math.Max(2*peer.StdDev, 2*own.StdDev))
}
