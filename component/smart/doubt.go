package smart

import (
	"math"
	"time"
)

const doubtEvidenceAge = 10 * time.Minute

// Doubt is runtime, target-local evidence. It never marks a node unhealthy.
type Doubt struct {
	TTFB, Download bool
	Generation     uint64
}

func (d Doubt) Active() bool { return d.TTFB || d.Download }

// A bounded ring caps evidence at one vote per connection. Download needs
// three bad completed transfers; TTFB needs two independent first reads.
type doubtVote struct {
	connection uint64
	count      int
}
type qualityDoubt struct {
	reference, deviation float64
	samples, bad, good   int
	active               bool
	last, started        time.Time
	votes                [16]doubtVote
	next                 int
	lastGood             uint64
}

func (q *qualityDoubt) observe(value float64, connection uint64, download bool, now time.Time) bool {
	if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
		return false
	}
	was := q.active
	if !q.last.IsZero() && (now.Sub(q.last) > doubtEvidenceAge || (!q.started.IsZero() && now.Sub(q.started) > doubtEvidenceAge)) {
		*q = qualityDoubt{}
	}
	q.last = now
	if q.samples < 3 {
		q.reference = applyEMA(q.reference, value, q.samples > 0)
		q.samples++
		return false
	}
	abnormal := value > q.reference*1.2 && value-q.reference > math.Max(50, 2*q.deviation)
	if download {
		abnormal = value < q.reference*.6 && q.reference-value > 2*q.deviation
	}
	if abnormal {
		q.good = 0
		q.lastGood = 0
		if q.started.IsZero() {
			q.started = now
		}
		threshold := 2
		if download {
			threshold = 3
		}
		var vote *doubtVote
		for i := range q.votes {
			if q.votes[i].connection == connection && q.votes[i].count > 0 {
				vote = &q.votes[i]
				break
			}
		}
		if vote == nil {
			vote = &q.votes[q.next]
			*vote = doubtVote{connection: connection}
			q.next = (q.next + 1) % len(q.votes)
		}
		if vote.count == 0 {
			vote.count++
			q.bad++
			q.good = 0
		}
		if q.bad >= threshold {
			q.active = true
		}
	} else {
		if q.active {
			// Recovery also requires independent flows, not a single burst.
			if q.lastGood != connection {
				q.good++
				q.lastGood = connection
			}
			if q.good >= 2 {
				q.active = false
				q.bad = 0
				q.good = 0
				q.votes = [16]doubtVote{}
				q.started = time.Time{}
			}
		} else {
			if q.bad > 0 {
				q.bad--
			}
			q.deviation = applyEMA(q.deviation, math.Abs(value-q.reference), q.samples > 3)
			q.reference = applyEMA(q.reference, value, true)
			q.samples++
			if q.bad == 0 {
				q.started = time.Time{}
				q.votes = [16]doubtVote{}
			}
		}
	}
	return !was && q.active
}

func (rt *RouteTable) ObserveDoubt(key, domain, proxy string, value float64, connection uint64, download bool, now time.Time) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	dc := rt.getOrCreateDomainCell(rt.getOrCreateRow(key), domain)
	cell := rt.getOrCreateCell(dc, proxy)
	q := &cell.ttfbDoubt
	if download {
		q = &cell.downloadDoubt
	}
	if *q == nil {
		*q = &qualityDoubt{}
	}
	return (*q).observe(value, connection, download, now)
}

func doubtFor(dc *domainCell, now time.Time) Doubt {
	d := Doubt{Generation: dc.bestGeneration}
	if c := dc.proxies[dc.tcpBestProxy]; c != nil {
		d.TTFB = c.ttfbDoubt != nil && c.ttfbDoubt.active && now.Sub(c.ttfbDoubt.last) < doubtEvidenceAge && now.Sub(c.ttfbDoubt.started) < doubtEvidenceAge
		d.Download = c.downloadDoubt != nil && c.downloadDoubt.active && now.Sub(c.downloadDoubt.last) < doubtEvidenceAge && now.Sub(c.downloadDoubt.started) < doubtEvidenceAge
	}
	return d
}

func (rt *RouteTable) CurrentDoubt(key, domain string, now time.Time) Doubt {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	if row := rt.rows[key]; row != nil {
		if dc := row.domain(domain); dc != nil {
			return doubtFor(dc, now)
		}
	}
	return Doubt{}
}

// ClaimDoubtTrial serializes route-local trials and backs off when every tested
// alternative is also slow. Call only after finding an eligible challenger.
func (rt *RouteTable) ClaimDoubtTrial(key, domain, best string, now time.Time) uint64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if row := rt.rows[key]; row != nil {
		if dc := row.domain(domain); dc != nil && dc.tcpBestProxy == best && doubtFor(dc, now).Active() && !now.Before(dc.doubtLeaseUntil) && !now.Before(dc.doubtNextTrial) {
			dc.doubtLeaseUntil = now.Add(30 * time.Second)
			dc.doubtNextTrial = now.Add(5 * time.Second)
			dc.doubtTrial++
			return dc.doubtTrial
		}
	}
	return 0
}

func (rt *RouteTable) FinishDoubtTrial(key, domain string, generation, trial uint64) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if row := rt.rows[key]; row != nil {
		if dc := row.domain(domain); dc != nil && dc.bestGeneration == generation && dc.doubtTrial == trial {
			dc.doubtLeaseUntil = time.Time{}
		}
	}
}
