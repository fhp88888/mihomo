package outboundgroup

import (
	"context"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/dialer"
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
	rediscoverEvery = 25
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
	shadowed          map[string]time.Time // shadow probe start per node
	tls               bool                 // a replay-safe ClientHello was seen
	// Bulk speed-trial chain for the current Best (see finishBulkTrial).
	bulkChainBest   string
	bulkDamage      float64 // measured trial loss, in incumbent-connection units
	bulkTrialActive bool
	bulkChainDone   bool
	last            time.Time
}

// smartBulkTrialBudget bounds the measured loss one Best's speed-trial chain
// may spend, in units of one incumbent bulk connection.
const smartBulkTrialBudget = 1.0

// finishBulkTrial settles a bulk speed trial after its connection closed and
// promotion was decided. A promoted trial starts a new chain at the next plan.
// A losing trial charges its measured loss: a trial on a node about as fast as
// the incumbent cost little and the chain continues; the chain stops once the
// losses reach one incumbent connection, or when the trial measured no speed.
func (s *Smart) finishBulkTrial(st *businessExplorationState, key, domain, incumbent, trial string) {
	s.explorationMu.Lock()
	defer s.explorationMu.Unlock()
	st.bulkTrialActive = false
	if st.bulkChainBest != incumbent {
		return
	}
	if current, _ := s.routeTable.GetBestProxy(key, domain); current != incumbent {
		return
	}
	incumbentSpeed, incumbentOK := s.routeTable.ProxySpeed(key, domain, incumbent)
	trialSpeed, trialOK := s.routeTable.ProxySpeed(key, domain, trial)
	if !incumbentOK || !trialOK || trialSpeed <= 0 {
		st.bulkChainDone = true
		return
	}
	st.bulkDamage += math.Max(0, incumbentSpeed/trialSpeed-1)
	st.bulkChainDone = st.bulkDamage >= smartBulkTrialBudget
	log.Debugln("[SmartExplore] bulk-trial bucket=%s incumbent=%s trial=%s damage=%.2f done=%t", domain, incumbent, trial, st.bulkDamage, st.bulkChainDone)
}

// Caller holds explorationMu. selectBulkSpeedChallenger picks, among eligible
// nodes without a speed sample on this bucket, the one the bucket's own
// evidence ranks first: first-read evidence measures the path to this target,
// URL-test only orders nodes this bucket has never seen.
func (s *Smart) selectBulkSpeedChallenger(st *businessExplorationState, key, domain, best string, ps []C.Proxy) C.Proxy {
	bestPrior, hasBestPrior := s.routeTable.ProxyTTFBPrior(key, domain, best)
	bestDelay := proxyURLTestDelay(ps, best, s.testUrl)
	eligible := make([]C.Proxy, 0, len(ps))
	for _, p := range ps {
		name := p.Name()
		if name == best || st.inflight[name] > 0 || !p.AliveForTestUrl(s.testUrl) ||
			s.routeTable.ProxyFailedCount(key, domain, name) > 0 || s.routeTable.ProxyHasSpeedSample(key, domain, name) ||
			!explorationCostAllowed(explorationURLTestDelay(p, s.testUrl), bestDelay, bestPrior, hasBestPrior) {
			continue
		}
		eligible = append(eligible, p)
	}
	if ranked := s.rankCandidates(key, domain, eligible, nil); len(ranked) > 0 {
		return ranked[0]
	}
	return nil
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
		log.Debugln("[SmartExplore] candidate bucket=%s call=%d proxy=%s delay=%d best_ttfb=%.0f has_best_ttfb=%t cost_ok=%t prior_ok=%t", domain, st.calls, name, explorationURLTestDelay(p, s.testUrl), bestPrior.Mean, hasBestPrior, costOK, priorOK)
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
	// A bulk bucket cannot compare speed through first-read evidence, so a Best
	// with a measured speed runs a chain of speed trials, one at a time, until
	// a trial is promoted (a new chain starts) or the measured losses reach the
	// budget (finishBulkTrial).
	bulkTrial := false
	if challenger == nil && best != "" && !st.bulkTrialActive && s.routeTable.BulkBestMeasured(key, domain, best) {
		if st.bulkChainBest != best {
			st.bulkChainBest, st.bulkDamage, st.bulkChainDone = best, 0, false
		}
		if !st.bulkChainDone {
			if p := s.selectBulkSpeedChallenger(st, key, domain, best, healthy); p != nil {
				challenger, bulkTrial = p, true
				st.bulkTrialActive = true
			}
		}
	}
	// Shadow probes replace cold business trials on routes that carry TLS.
	cold := !st.tls && challenger == nil && call >= 2 && st.coldTrials < 2 && (capturedBest == "" || best != "")
	if cold {
		challenger = s.selectBusinessChallenger(st, key, domain, best, healthy, true)
	}
	phase := "normal"
	roll := false
	if challenger != nil {
		if cold {
			phase = "cold"
			st.coldTrials++
		} else if bulkTrial {
			phase = "bulk"
		} else {
			phase = "doubt"
		}
	} else if best != "" {
		// After the cold trials, a mature route re-explores at one fixed slow
		// cadence. Coverage of every candidate is not a goal: each trial
		// spends a whole connection on an unmeasured node, and on routes with
		// few connections the trials cost more than the nodes they find.
		every := uint64(rediscoverEvery)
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

// ── Shadow probes ───────────────────────────────────────────
//
// A cold business trial spends a whole client connection (on HTTP/2, a page's
// worth of requests) on an unmeasured node. A shadow probe measures the same
// first-read TTFB without that cost: the client's TLS ClientHello is copied to
// up to smartShadowPerConn candidates, timed to the first byte of the server's
// answer, and closed. The node protocol (SS, Trojan, VLESS, Reality, ...) is
// below this layer: Smart only writes the client's own bytes into the tunnel
// that proxy.DialContext returns. A measured node takes traffic only through
// the normal route order and close-time promotion.

const (
	smartShadowPerConn  = 2
	smartShadowInflight = 8 // per Smart group
	smartShadowTimeout  = 5 * time.Second
	smartShadowRetry    = 10 * time.Minute // per route and node, success or not
)

// shadowEligible: HTTPS business traffic of an automatic route. The first
// write must still prove itself a replay-safe ClientHello.
func (s *Smart) shadowEligible(m *C.Metadata) bool {
	return m.DstPort == 443 && m.Type != C.INNER && s.selected == ""
}

// replaySafeClientHello accepts exactly one complete TLS ClientHello record
// without the early_data extension, so a copy can never replay application
// data. Anything else (plain HTTP, split or trailing records, 0-RTT) is refused.
func replaySafeClientHello(b []byte) bool {
	if len(b) < 9 || b[0] != 0x16 || b[1] != 3 {
		return false
	}
	if 5+(int(b[3])<<8|int(b[4])) != len(b) {
		return false
	}
	h := b[5:]
	if h[0] != 1 || 4+(int(h[1])<<16|int(h[2])<<8|int(h[3])) != len(h) {
		return false
	}
	p := h[4:]
	skip := func(n int) bool {
		if len(p) < n {
			return false
		}
		p = p[n:]
		return true
	}
	vec := func(lenBytes int) bool {
		if len(p) < lenBytes {
			return false
		}
		n := 0
		for i := 0; i < lenBytes; i++ {
			n = n<<8 | int(p[i])
		}
		return skip(lenBytes + n)
	}
	if !skip(2+32) || !vec(1) || !vec(2) || !vec(1) {
		return false
	}
	if len(p) == 0 {
		return true
	}
	if len(p) < 2 || 2+(int(p[0])<<8|int(p[1])) != len(p) {
		return false
	}
	p = p[2:]
	for len(p) >= 4 {
		typ, n := int(p[0])<<8|int(p[1]), int(p[2])<<8|int(p[3])
		if typ == 42 { // early_data
			return false
		}
		if !skip(4 + n) {
			return false
		}
	}
	return len(p) == 0
}

// shadowCandidates reserves up to smartShadowPerConn unmeasured nodes in
// URL-test order that pass the existing exploration cost gate.
func (s *Smart) shadowCandidates(m *C.Metadata, key, domain, serving string) []C.Proxy {
	ps := s.responseCandidates(m, s.GetProxies(false), false)
	ordered := make([]C.Proxy, 0, len(ps))
	for _, p := range ps {
		if p.AliveForTestUrl(s.testUrl) {
			ordered = append(ordered, p)
		}
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		return explorationURLTestDelay(ordered[i], s.testUrl) < explorationURLTestDelay(ordered[j], s.testUrl)
	})
	best, _ := s.routeTable.GetBestProxy(key, domain)
	bestPrior, hasBestPrior := s.routeTable.ProxyTTFBPrior(key, domain, best)
	bestDelay := proxyURLTestDelay(ordered, best, s.testUrl)
	now := time.Now()

	s.explorationMu.Lock()
	defer s.explorationMu.Unlock()
	st := s.explorationRoutes[explorationRouteKey{key, domain}]
	if st == nil {
		return nil
	}
	st.tls = true
	if st.shadowed == nil {
		st.shadowed = map[string]time.Time{}
	}
	var out []C.Proxy
	for _, p := range ordered {
		if len(out) == smartShadowPerConn || s.shadowInflight >= smartShadowInflight {
			break
		}
		name := p.Name()
		if name == serving || now.Sub(st.shadowed[name]) < smartShadowRetry ||
			s.routeTable.ProxyHasTTFBSample(key, domain, name) || s.routeTable.ProxyFailedCount(key, domain, name) > 0 ||
			!explorationCostAllowed(explorationURLTestDelay(p, s.testUrl), bestDelay, bestPrior, hasBestPrior) {
			continue
		}
		st.shadowed[name] = now
		s.shadowInflight++
		out = append(out, p)
	}
	return out
}

// startShadowProbes copies hello (already validated) to reserved candidates.
// It returns at once: selection reads host status, so it must not delay the
// client's first write.
func (s *Smart) startShadowProbes(m *C.Metadata, key, domain, serving string, hello []byte) {
	s.responseMu.Lock()
	if s.responseClosed || s.ctx == nil || s.ctx.Err() != nil {
		s.responseMu.Unlock()
		return
	}
	s.responseWG.Add(1)
	s.responseMu.Unlock()
	m = m.Clone()
	go func() {
		defer s.responseWG.Done()
		var wg sync.WaitGroup
		for _, p := range s.shadowCandidates(m, key, domain, serving) {
			wg.Add(1)
			go func(p C.Proxy) {
				defer wg.Done()
				defer s.finishShadow()
				s.shadowProbe(p, m.Clone(), key, domain, hello)
			}(p)
		}
		wg.Wait()
	}()
}

func (s *Smart) finishShadow() {
	s.explorationMu.Lock()
	s.shadowInflight--
	s.explorationMu.Unlock()
}

// shadowProbe times dial start to the first byte answering the ClientHello,
// the same span a business connection reports as TTFB. Failures are not
// evidence against the node: the probe may race the target's own limits.
func (s *Smart) shadowProbe(p C.Proxy, m *C.Metadata, key, domain string, hello []byte) {
	ctx, cancel := context.WithTimeout(s.ctx, smartShadowTimeout)
	defer cancel()
	// tcp_connect is the raw TCP connect to the node, 0 when a multiplexing
	// protocol (e.g. AnyTLS) reuses an idle session, as on business dials.
	dialCtx, timer := dialer.WithConnTimer(ctx)
	start := time.Now()
	conn, err := p.DialContext(dialCtx, m)
	if err != nil {
		log.Debugln("[SmartShadow] bucket=%s proxy=%s dial failed latency_update=false ttfb_update=false: %v", domain, p.Name(), err)
		return
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	connect := time.Since(start).Milliseconds()
	if _, err = conn.Write(hello); err != nil {
		log.Debugln("[SmartShadow] bucket=%s proxy=%s write failed latency_update=false ttfb_update=false: %v", domain, p.Name(), err)
		return
	}
	var first [1]byte
	n, err := conn.Read(first[:])
	ttfb := time.Since(start).Milliseconds()
	// A handshake record answers the hello; an alert or anything else is not
	// a usable first-read sample.
	if n == 0 || first[0] != 0x16 {
		log.Debugln("[SmartShadow] bucket=%s proxy=%s no handshake answer after %dms latency_update=false ttfb_update=false: %v", domain, p.Name(), ttfb, err)
		return
	}
	if s.ctx.Err() != nil {
		return
	}
	if connect < 1 {
		connect = 1
	}
	if ttfb < 1 {
		ttfb = 1
	}
	latencyUpdated := s.recordDialLatency(key, domain, p.Name(), &tcpTimingConn{Conn: conn, tcpConnectTime: timer.Duration()}, connect)
	s.routeTable.UpdateExplorationTTFB(key, domain, p.Name(), ttfb)
	log.Debugln("[SmartShadow] bucket=%s proxy=%s latency=%dms tcp_connect=%dms ttfb=%dms latency_update=%t ttfb_update=true",
		domain, p.Name(), connect, timer.Duration().Milliseconds(), ttfb, latencyUpdated)
}
