package smart

import "math"

const scorePromotionRatio = 1.05

// ConnectionScoreSample identifies valid observations of the served connection.
// Missing dimensions are omitted on both sides of the historical comparison.
type ConnectionScoreSample struct {
	TTFB                 int64
	Speed, PkgLoss       float64
	HasSpeed, HasPkgLoss bool
}

// PromoteConnectionScore compares updated challenger EMA with incumbent EMA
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
	dc := row.domain(domain)
	if dc == nil || dc.tcpBestProxy != incumbent || dc.bestGeneration != generation {
		return 0, 0, false
	}
	best, candidate := dc.proxies[incumbent], dc.proxies[challenger]
	if best == nil || candidate == nil || !best.HasTTFBSample || !candidate.HasTTFBSample {
		return 0, 0, false
	}
	candidateScore, bestScore := comparableScores(candidate, best, sample.HasSpeed, sample.HasPkgLoss)
	if candidateScore <= scorePromotionRatio*bestScore {
		return candidateScore, bestScore, false
	}
	rt.setDomainState(key, domain, challenger, true, true)
	return candidateScore, bestScore, true
}

// comparableScores scores two cells on the dimensions both have measured. An
// unmeasured dimension is never a numeric advantage for either side.
func comparableScores(candidate, best *proxyCell, withSpeed, withLoss bool) (float64, float64) {
	var candidateSpeed, bestSpeed, candidateLoss, bestLoss float64
	if withSpeed && best.HasSpeedSample && candidate.HasSpeedSample {
		candidateSpeed, bestSpeed = candidate.Speed, best.Speed
	}
	if withLoss && best.HasPkgLossSample && candidate.HasPkgLossSample {
		candidateLoss, bestLoss = candidate.PkgLoss, best.PkgLoss
	}
	return calculateScore(candidate.TTFB, candidateSpeed, candidateLoss, candidate.FailedCount, candidate.Jitter),
		calculateScore(best.TTFB, bestSpeed, bestLoss, best.FailedCount, best.Jitter)
}

// ChallengerClearsMargin applies the promotion rule before a request is routed
// away from the incumbent, so traffic moves on the same evidence that moves
// the Best label. An incumbent without first-read evidence has nothing to
// defend; a challenger without it cannot claim an advantage.
func (rt *RouteTable) ChallengerClearsMargin(key, domain, incumbent, challenger string) bool {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row := rt.rows[key]
	if row == nil {
		return true
	}
	dc := row.domain(domain)
	if dc == nil {
		return true
	}
	best, candidate := dc.proxies[incumbent], dc.proxies[challenger]
	if best == nil || !best.HasTTFBSample {
		return true
	}
	if candidate == nil || !candidate.HasTTFBSample {
		return false
	}
	// On a bulk bucket a connection's time is mostly transfer, so first-read
	// evidence alone says little about the challenger. Against an incumbent
	// with a measured speed it cannot claim an advantage.
	if dc.bulk && best.HasSpeedSample && !candidate.HasSpeedSample {
		return false
	}
	candidateScore, bestScore := comparableScores(candidate, best, true, true)
	return candidateScore > scorePromotionRatio*bestScore
}

// BulkTransferBytes marks a connection whose time is dominated by transfer:
// at 10 Mbps it takes about 1.7 s, against a first byte of a few hundred ms.
const BulkTransferBytes = 2 << 20

// NoteBulkTransfer records that a served connection on this bucket downloaded
// at least BulkTransferBytes. The mark is runtime only.
func (rt *RouteTable) NoteBulkTransfer(key, domain string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.rows[key]
	if row == nil {
		return
	}
	if dc := row.domain(domain); dc != nil {
		dc.bulk = true
	}
}

// BulkBestMeasured reports whether the bucket is bulk and best has a measured
// speed on it, so a speed trial has something to compare with.
func (rt *RouteTable) BulkBestMeasured(key, domain, best string) bool {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	cell := rt.cellLocked(key, domain, best)
	return cell != nil && cell.HasSpeedSample && rt.rows[key].domain(domain).bulk
}

// ProxyHasSpeedSample reports whether proxy has a speed sample on the bucket.
func (rt *RouteTable) ProxyHasSpeedSample(key, domain, proxy string) bool {
	_, ok := rt.ProxySpeed(key, domain, proxy)
	return ok
}

// ProxySpeed returns proxy's speed EMA on the bucket, if it has a sample.
func (rt *RouteTable) ProxySpeed(key, domain, proxy string) (float64, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	cell := rt.cellLocked(key, domain, proxy)
	if cell == nil || !cell.HasSpeedSample {
		return 0, false
	}
	return cell.Speed, true
}

// cellLocked returns the bucket's cell for proxy, or nil. Caller holds rt.mu.
func (rt *RouteTable) cellLocked(key, domain, proxy string) *proxyCell {
	row := rt.rows[key]
	if row == nil {
		return nil
	}
	dc := row.domain(domain)
	if dc == nil {
		return nil
	}
	return dc.proxies[proxy]
}
