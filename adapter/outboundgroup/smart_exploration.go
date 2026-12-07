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

// Business exploration assigns one real client connection to a challenger;
// it creates no independent probe request. This file owns timing, candidates,
// risk gates, reservations, and exploration outcome policy. Routing owns dials
// and shared feedback collection; RouteTable owns observations and priors.

const (
	// Explicit exploration is suppressed only when aggregate TTFB evidence says
	// the challenger is both materially harmful and unable to beat the current
	// best even at one standard deviation below its mean.
	smartExploreMinGainMs = 25.0
	// Promotion has a separate threshold from exploration risk pruning.
	smartPromotionMinGainMs     = 35.0
	smartExploreMinDamageBudget = 250.0
	smartExploreDamageFraction  = 0.35
	// rediscoverEvery is the mature-route cadence in business connections.
	rediscoverEvery     = 25
	initialExploreEvery = 5
	fastExploreEvery    = 2
	// smartReviewAge: a measured node not sampled for this long is reviewed
	// before the score ranking is consulted. Matches the TTFB aging time.
	smartReviewAge = 10 * time.Minute
)

// explorationRouteKey scopes scheduling to one route and target domain.
type explorationRouteKey struct{ routeKey, domain string }

// Scheduling state only; observations and priors remain in RouteTable.
type businessExplorationState struct {
	calls, coldTrials int
	tried             map[string]bool
	doubtTried        map[string]time.Time
	inflight          map[string]int
	last              time.Time
}

// explorationDecision carries a reserved choice; routing owns the actual dial.
type explorationDecision struct {
	state                          *businessExplorationState
	initial, challenger            C.Proxy
	incumbent, capturedBest, phase string
	call, trials                   int
	roll                           bool
	doubt                          smart.Doubt
	doubtTrial                     uint64
}

func explorationURLTestDelay(p C.Proxy, url string) uint16 {
	d := p.LastDelayForTestUrl(url)
	if d == 0 {
		return 65535
	}
	return d
}

// explorationCostAllowed compares like with like: the candidate's URL-test
// delay against the incumbent's, both measured with the same request to the
// same host. The difference estimates the extra path cost the candidate adds,
// and it may not exceed the damage budget a trial is allowed to risk. URL-test
// delay is not compared with target TTFB: it spans a full HTTPS request to
// another host, so it exceeds a good TTFB and would close every trial.
// Without a measured incumbent, leave discovery unrestricted.
func explorationCostAllowed(delay, bestDelay uint16, best smart.TTFBPrior, hasBest bool) bool {
	if !hasBest || best.Mean <= 0 || bestDelay == 65535 {
		return true
	}
	return delay != 65535 && float64(delay)-float64(bestDelay) <= explorationDamageBudget(best.Mean)
}

// explorationDamageBudget is the TTFB a single trial may lose against the
// incumbent's mean.
func explorationDamageBudget(bestMean float64) float64 {
	return math.Max(bestMean*smartExploreDamageFraction, smartExploreMinDamageBudget)
}

func proxyURLTestDelay(ps []C.Proxy, name, url string) uint16 {
	for _, p := range ps {
		if p.Name() == name {
			return explorationURLTestDelay(p, url)
		}
	}
	return 65535
}

// Caller holds explorationMu. Choose the fastest eligible untried node by URL-test.
// Mature rolls may re-evaluate measured nodes once no new candidate remains.
func (s *Smart) selectBusinessChallenger(st *businessExplorationState, key, domain, best string, ps []C.Proxy, cold bool) C.Proxy {
	return s.selectBusinessChallengerWithCooldown(st, key, domain, best, ps, cold, false)
}

func (s *Smart) selectBusinessDoubtChallenger(st *businessExplorationState, key, domain, best string, ps []C.Proxy) C.Proxy {
	return s.selectBusinessChallengerWithCooldown(st, key, domain, best, ps, false, true)
}

func (s *Smart) selectBusinessChallengerWithCooldown(st *businessExplorationState, key, domain, best string, ps []C.Proxy, cold, doubt bool) C.Proxy {
	if len(ps) == 0 {
		return nil
	}
	ordered := append([]C.Proxy(nil), ps...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return explorationURLTestDelay(ordered[i], s.testUrl) < explorationURLTestDelay(ordered[j], s.testUrl)
	})
	bestPrior, hasBestPrior := s.routeTable.ProxyTTFBPrior(key, domain, best)
	bestDelay := proxyURLTestDelay(ps, best, s.testUrl)
	tested := []C.Proxy{}
	var untried C.Proxy
	for _, p := range ordered {
		name := p.Name()
		if doubt {
			if _, cooling := st.doubtTried[name]; cooling {
				continue
			}
		}
		costOK := explorationCostAllowed(explorationURLTestDelay(p, s.testUrl), bestDelay, bestPrior, hasBestPrior)
		if name == best || st.inflight[name] > 0 || !p.AliveForTestUrl(s.testUrl) || s.routeTable.ProxyFailedCount(key, domain, name) > 0 {
			continue
		}
		priorOK := s.explorationWorthRisk(key, domain, best, name)
		log.Debugln("[SmartExplore] candidate target=%s call=%d proxy=%s delay=%d best_ttfb=%.0f has_best_ttfb=%t cost_ok=%t prior_ok=%t", domain, st.calls, name, explorationURLTestDelay(p, s.testUrl), bestPrior.Mean, hasBestPrior, costOK, priorOK)
		if !costOK || !priorOK {
			continue
		}
		hasTTFB := s.routeTable.ProxyHasTTFBSample(key, domain, name)
		if untried == nil && !st.tried[name] && !hasTTFB {
			untried = p
		}
		if !cold && hasTTFB {
			tested = append(tested, p)
		}
	}
	if untried != nil {
		return untried
	}
	if !cold {
		if p := s.stalestTested(key, domain, tested); p != nil {
			return p
		}
		if ranked := s.rankCandidates(key, domain, tested, nil); len(ranked) > 0 {
			return ranked[0]
		}
	}
	return nil
}

// stalestTested spends a review on the measured node whose evidence is oldest,
// once that evidence is older than the aging time. Ranking by stale scores
// would keep reviewing the current runner-up, and a node that was slow during
// a transient fault would never be measured again.
func (s *Smart) stalestTested(key, domain string, tested []C.Proxy) C.Proxy {
	now := time.Now()
	var stalest C.Proxy
	oldest := smartReviewAge
	for _, p := range tested {
		if age, ok := s.routeTable.ProxyTTFBAge(key, domain, p.Name(), now); ok && age >= oldest {
			stalest, oldest = p, age
		}
	}
	return stalest
}

// explorationWorthRisk compares optimistic discovery gain with expected
// request damage. Missing evidence remains explorable. A challenger is pruned
// only when its expected TTFB exceeds a conservative damage budget and its
// one-sigma optimistic estimate still offers no meaningful gain.
func (s *Smart) explorationWorthRisk(key, domain, bestName, challengerName string) bool {
	best, bestOK := s.routeTable.ProxyTTFBPrior(key, domain, bestName)
	// Unrelated destinations are not evidence against a proxy's first trial on
	// this route family. Use nearby hostname evidence when it exists.
	challenger, challengerOK := s.routeTable.SimilarTTFBPrior(key, domain, challengerName)
	if !bestOK || !challengerOK {
		return true
	}
	optimisticChallenger := challenger.Mean - challenger.StdDev
	potentialGain := best.Mean - optimisticChallenger
	if potentialGain < 0 {
		potentialGain = 0
	}
	// Related-domain failures discount exploration's benefit, not the damage
	// budget. Low-damage and missing-TTFB candidates keep their existing paths.
	sharedFailedCount := s.routeTable.SimilarFailedCount(key, domain, challengerName)
	potentialGain *= math.Pow(0.8, sharedFailedCount)
	potentialDamage := challenger.Mean - best.Mean
	if potentialDamage < 0 {
		potentialDamage = 0
	}
	damageBudget := explorationDamageBudget(best.Mean)
	futureGain := potentialGain * s.routeTable.ExpectedFutureRequests(domain, 30*time.Second)
	riskBudget := potentialDamage
	if risk, ok := s.routeTable.ExplorationRisk(domain, challengerName); ok {
		riskBudget = math.Max(riskBudget, math.Max(0, risk.Mean+1.282*risk.StdDev))
	}
	allowed := potentialDamage <= damageBudget || potentialGain >= smartExploreMinGainMs && futureGain >= riskBudget
	if !allowed {
		log.Debugln("[Smart] skip challenger %s for %s: prior mean=%.0fms stddev=%.0fms best=%.0fms gain=%.0fms damage=%.0fms budget=%.0fms samples=%d shared_failed=%.2f",
			challengerName, domain, challenger.Mean, challenger.StdDev, best.Mean, potentialGain, potentialDamage, damageBudget, challenger.Samples, sharedFailedCount)
	}
	return allowed
}

// planBusinessExploration keeps selection and reservations in one critical section.
func (s *Smart) planBusinessExploration(key, domain string, healthy []C.Proxy) explorationDecision {
	s.explorationMu.Lock()
	if s.explorationRoutes == nil {
		s.explorationRoutes = map[explorationRouteKey]*businessExplorationState{}
	}
	id := explorationRouteKey{key, domain}
	st := s.explorationRoutes[id]
	if st == nil {
		if len(s.explorationRoutes) >= 1024 {
			var oldest explorationRouteKey
			var stamp time.Time
			for k, v := range s.explorationRoutes {
				if stamp.IsZero() || v.last.Before(stamp) {
					oldest, stamp = k, v.last
				}
			}
			delete(s.explorationRoutes, oldest)
		}
		st = &businessExplorationState{tried: map[string]bool{}, inflight: map[string]int{}}
		s.explorationRoutes[id] = st
	}
	st.calls++
	st.last = time.Now()
	call := st.calls
	best, _ := s.routeTable.GetBestProxy(key, domain)
	capturedBest := best
	available := false
	for _, p := range healthy {
		if p.Name() == best {
			available = true
		}
	}
	if !available {
		best = ""
	}
	var challenger C.Proxy
	var initial C.Proxy
	now := time.Now()
	doubt := s.routeTable.CurrentDoubt(key, domain, now)
	// One trial per route, at most four triggered trials per group per 30s.
	kept := s.doubtTrials[:0]
	for _, at := range s.doubtTrials {
		if now.Sub(at) < 30*time.Second {
			kept = append(kept, at)
		}
	}
	s.doubtTrials = kept
	var doubtTrial uint64
	if best != "" && doubt.Active() && len(s.doubtTrials) < 4 {
		if st.doubtTried == nil {
			st.doubtTried = map[string]time.Time{}
		}
		for name, at := range st.doubtTried {
			if now.Sub(at) >= 30*time.Second {
				delete(st.doubtTried, name)
			}
		}
		p := s.selectBusinessDoubtChallenger(st, key, domain, best, healthy)
		if p != nil {
			doubtTrial = s.routeTable.ClaimDoubtTrial(key, domain, best, now)
		}
		if doubtTrial != 0 {
			challenger = p
			st.doubtTried[p.Name()] = now
			s.doubtTrials = append(s.doubtTrials, now)
		}
	}
	cold := challenger == nil && call >= 2 && st.coldTrials < 2 && (capturedBest == "" || best != "")
	if cold {
		challenger = s.selectBusinessChallenger(st, key, domain, best, healthy, true)
	}
	phase := "normal"
	roll := false
	if challenger != nil {
		if cold {
			phase = "cold"
			st.coldTrials++
		} else {
			phase = "doubt"
		}
	} else if best != "" {
		// Keep Beta's coverage- and demand-aware cadence after the initial budget.
		remaining := len(healthy)
		if remaining > 12 {
			remaining = 12
		}
		remaining -= s.routeTable.RouteTTFBProxyCount(key, domain)
		bestPrior, hasBestPrior := s.routeTable.ProxyTTFBPrior(key, domain, best)
		bestDelay := proxyURLTestDelay(healthy, best, s.testUrl)
		eligible := 0
		for _, p := range healthy {
			name := p.Name()
			if name != best && !st.tried[name] && st.inflight[name] == 0 && !s.routeTable.ProxyHasTTFBSample(key, domain, name) && s.routeTable.ProxyFailedCount(key, domain, name) == 0 && explorationCostAllowed(explorationURLTestDelay(p, s.testUrl), bestDelay, bestPrior, hasBestPrior) && s.explorationWorthRisk(key, domain, best, name) {
				eligible++
			}
		}
		if remaining > eligible {
			remaining = eligible
		}
		every := uint64(rediscoverEvery)
		if remaining > 0 {
			every = initialExploreEvery
			if s.routeTable.ExpectedRouteFutureRequests(key, domain, 30*time.Second) >= float64(remaining*4) {
				every = fastExploreEvery
			}
		}
		roll = s.routeTable.ShouldExplore(key, domain, every)
		if roll {
			challenger = s.selectBusinessChallenger(st, key, domain, best, healthy, false)
			if challenger != nil {
				phase = "roll"
			}
		}
	}
	if challenger != nil {
		st.tried[challenger.Name()] = true
		st.inflight[challenger.Name()]++
	}
	if challenger == nil && best == "" {
		if ranked := s.rankCandidates(key, domain, healthy, nil); len(ranked) > 0 {
			initial = ranked[0]
			st.tried[initial.Name()] = true
			st.inflight[initial.Name()]++
		}
	}
	trials := st.coldTrials
	s.explorationMu.Unlock()
	return explorationDecision{state: st, initial: initial, challenger: challenger, incumbent: best, capturedBest: capturedBest, phase: phase, call: call, trials: trials, roll: roll, doubt: doubt, doubtTrial: doubtTrial}
}

// reserveBusinessNode makes normal connections visible to challenger selection.
func (s *Smart) reserveBusinessNode(key, domain, name string) func() {
	s.explorationMu.Lock()
	st := s.explorationRoutes[explorationRouteKey{key, domain}]
	if st != nil {
		st.tried[name] = true
		st.inflight[name]++
	}
	s.explorationMu.Unlock()
	return s.explorationRelease(st, name)
}

func (s *Smart) explorationRelease(st *businessExplorationState, name string) func() {
	return func() {
		s.explorationMu.Lock()
		if st != nil {
			st.inflight[name]--
		}
		s.explorationMu.Unlock()
	}
}

// Capture before updating the candidate's TTFB, matching the existing feedback order.
func (s *Smart) explorationBaseline(key, domain, incumbent, challenger string) (smart.TTFBPrior, bool) {
	if challenger != "" && incumbent != "" {
		return s.routeTable.ProxyTTFBPrior(key, domain, incumbent)
	}
	return smart.TTFBPrior{}, false
}

// explorationReservationConn releases the in-flight node reservation on close.
// Both initial business dials and challenger trials hold these reservations.
type explorationReservationConn struct {
	C.Conn
	once    sync.Once
	release func()
	err     error
}

func (c *explorationReservationConn) Close() error {
	c.once.Do(func() { c.err = c.Conn.Close(); c.release() })
	return c.err
}

// Preserve protocol metadata through the lifecycle-only wrapper.
func (c *explorationReservationConn) Upstream() any { return c.Conn }
