package outboundgroup

import (
	"math"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const priorEvidenceAge = 120 * time.Minute

func (s *Smart) orderByPrior(st *businessExplorationState, key, domain, best string, ps []C.Proxy, now time.Time) C.Proxy {
	fallback := ps[0]
	winner := fallback
	bestPrior, bestOK := s.routeTable.CurrentTTFBPrior(key, domain, best)
	cutoff := now.Add(-priorEvidenceAge)
	bestGain := smartPromotionMinGainMs
	reliable := 0
	for _, p := range ps {
		prior, priorOK := s.routeTable.FreshSimilarTTFBPrior(key, domain, p.Name(), cutoff)
		gain := 0.0
		if bestOK && priorOK {
			gain = bestPrior.Mean - math.Max(10, bestPrior.StdDev) - prior.Mean - math.Max(15, prior.StdDev)
			if gain > smartPromotionMinGainMs {
				reliable++
				if gain > bestGain {
					bestGain = gain
					winner = p
				}
			}
		}
		log.Debugln("[SmartPrior] candidate target=%s call=%d proxy=%s source_cells=%d has_best_ttfb=%t guarded_gain=%.0fms", domain, st.calls, p.Name(), prior.Samples, bestOK, gain)
	}
	log.Debugln("[SmartPrior] order target=%s call=%d fallback=%s selected=%s adjusted=%t reliable=%d", domain, st.calls, fallback.Name(), winner.Name(), winner.Name() != fallback.Name(), reliable)
	return winner
}
