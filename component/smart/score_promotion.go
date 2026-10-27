package smart

import "math"

const scorePromotionRatio = 1.05

// ConnectionScoreSample contains only observations of the served connection.
// Missing dimensions are omitted on both sides, never borrowed from the
// challenger's EMA. Jitter and reliability remain historical quantities.
type ConnectionScoreSample struct {
	TTFB                 int64
	Speed, PkgLoss       float64
	HasSpeed, HasPkgLoss bool
}

// PromoteConnectionScore compares a raw challenger sample with incumbent EMA
// under one lock, including generation validation to reject late/ABA feedback.
// Require strictly more than 5% score gain; no separate TTFB gain is required.
func (rt *RouteTable) PromoteConnectionScore(key, domain, incumbent, challenger string, generation uint64, sample ConnectionScoreSample) (float64, float64, bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if sample.TTFB <= 0 || incumbent == challenger || math.IsNaN(sample.Speed) || math.IsInf(sample.Speed, 0) || sample.Speed < 0 || math.IsNaN(sample.PkgLoss) || math.IsInf(sample.PkgLoss, 0) || sample.PkgLoss < 0 || sample.PkgLoss > 1 {
		return 0, 0, false
	}
	row := rt.rows[key]
	if row == nil {
		return 0, 0, false
	}
	dc := row.domainTable[domain]
	if dc == nil || dc.tcpBestProxy != incumbent || dc.bestGeneration != generation {
		return 0, 0, false
	}
	best, candidate := dc.proxies[incumbent], dc.proxies[challenger]
	if best == nil || candidate == nil || !best.HasTTFBSample {
		return 0, 0, false
	}
	var candidateSpeed, bestSpeed, candidateLoss, bestLoss float64
	if sample.HasSpeed && best.HasSpeedSample {
		candidateSpeed, bestSpeed = sample.Speed, best.Speed
	}
	if sample.HasPkgLoss && best.HasPkgLossSample {
		candidateLoss, bestLoss = sample.PkgLoss, best.PkgLoss
	}
	candidateScore := calculateScore(sample.TTFB, candidateSpeed, candidateLoss, candidate.FailedCount, candidate.Jitter)
	bestScore := calculateScore(best.TTFB, bestSpeed, bestLoss, best.FailedCount, best.Jitter)
	if candidateScore <= scorePromotionRatio*bestScore {
		return candidateScore, bestScore, false
	}
	rt.setDomainState(key, domain, challenger, true, true, true)
	return candidateScore, bestScore, true
}
