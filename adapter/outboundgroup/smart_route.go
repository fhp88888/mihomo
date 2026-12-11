package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/callback"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

const (
	// smartUDPBestFreshness bounds how long a UDP best is reused without a
	// fresh evaluation.
	smartUDPBestFreshness   = 1 * time.Second
	smartTCPFallbackStagger = 200 * time.Millisecond
	// Give the leading candidate a fixed head start before starting fallback.
	smartFirstDialWindow = 300 * time.Millisecond
	// smartEarlyDeathLatencyLimit: a connection that fails before its first
	// byte within this window is treated as a dead proxy, not a slow target.
	smartEarlyDeathLatencyLimit = 5 * time.Second
	smartBestTag                = "Best"
)

func routeKey(metadata *C.Metadata) string {
	return smart.RouteFamily(targetHost(metadata))
}

func targetHost(metadata *C.Metadata) string {
	host := metadata.RoutingHost()
	if host == "" {
		return metadata.DstIP.Unmap().String()
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

func routeDomain(metadata *C.Metadata) string {
	return smart.DomainBucket(targetHost(metadata))
}

// tcpRoute implements the TCP routing strategy using the route table and probe coordinator.
func (s *Smart) tcpRoute(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	key := routeKey(metadata)
	domain := routeDomain(metadata)
	proxies := s.GetProxies(true)

	// If manually selected, use that proxy directly
	if s.selected != "" {
		for _, p := range proxies {
			if p.Name() == s.selected {
				dialCtx, dialCancel := context.WithTimeout(ctx, C.DefaultTCPTimeout)
				defer dialCancel()
				return s.dialAndWrap(dialCtx, p, metadata, key, domain)
			}
		}
		return nil, fmt.Errorf("selected proxy %q not found", s.selected)
	}

	proxies = s.responseCandidates(metadata, proxies, true)
	if len(proxies) == 0 {
		return nil, errors.New("no accessible proxies for target")
	}

	// Use bounded early business trials, then coverage-aware exploration rolls.
	// Candidate selection and reservations live in smart_exploration.go;
	// scoring, feedback, and normal recovery retain the existing route policy.
	return s.routeWithBusinessExploration(ctx, metadata, key, domain, proxies)
}

func (s *Smart) routeWithBusinessExploration(ctx context.Context, m *C.Metadata, key, domain string, ps []C.Proxy) (C.Conn, error) {
	healthy := []C.Proxy{}
	for _, p := range ps {
		if p.AliveForTestUrl(s.testUrl) {
			healthy = append(healthy, p)
		}
	}
	if len(healthy) == 0 {
		if err := s.waitForHealthRecovery(ctx); err != nil {
			return nil, err
		}
		ps = s.responseCandidates(m, s.GetProxies(true), true)
		for _, p := range ps {
			if p.AliveForTestUrl(s.testUrl) {
				healthy = append(healthy, p)
			}
		}
		if len(healthy) == 0 {
			return nil, errors.New("no healthy business exploration candidates")
		}
	}
	decision := s.planBusinessExploration(key, domain, healthy)
	st, initial, challenger := decision.state, decision.initial, decision.challenger
	best, capturedBest := decision.incumbent, decision.capturedBest
	call, trials, roll, phase := decision.call, decision.trials, decision.roll, decision.phase
	if challenger == nil {
		log.Debugln("[SmartExplore] decision bucket=%s call=%d phase=normal cold_trials=%d roll=%t", domain, call, trials, roll)
		if initial == nil {
			return s.routeWithoutExploration(ctx, m, key, domain, healthy)
		}
		return s.dialReservedOrFallback(ctx, m, key, domain, healthy, initial, capturedBest, false, s.explorationRelease(st, initial.Name()))
	}
	log.Debugln("[SmartExplore] decision bucket=%s call=%d phase=%s proxy=%s incumbent=%s cold_trials=%d roll=%t", domain, call, phase, challenger.Name(), best, trials, roll)
	releaseReservation := s.explorationRelease(st, challenger.Name())
	release := func() {
		releaseReservation()
		if phase == "doubt" {
			s.routeTable.FinishDoubtTrial(key, domain, decision.doubt.Generation, decision.doubtTrial)
		}
		if phase == "bulk" {
			s.finishBulkTrial(st, key, domain, best, challenger.Name())
		}
	}
	return s.dialReservedOrFallback(ctx, m, key, domain, healthy, challenger, best, true, release)
}

// dialReservedOrFallback dials a reserved planner choice. On failure it
// releases the reservation and falls back to the normal route over the other
// healthy proxies.
func (s *Smart) dialReservedOrFallback(ctx context.Context, m *C.Metadata, key, domain string, healthy []C.Proxy, p C.Proxy, incumbent string, trial bool, release func()) (C.Conn, error) {
	conn, err := s.dialBusinessRoute(ctx, m, key, domain, p, incumbent, trial)
	if err == nil {
		return &explorationReservationConn{Conn: conn, release: release}, nil
	}
	release()
	if ctx.Err() != nil || tunnel.ShouldStopRetry(err) {
		return nil, err
	}
	remaining := make([]C.Proxy, 0, len(healthy))
	for _, other := range healthy {
		if other.Name() != p.Name() {
			remaining = append(remaining, other)
		}
	}
	if len(remaining) == 0 {
		return nil, err
	}
	return s.routeWithoutExploration(ctx, m, key, domain, remaining)
}

func (s *Smart) routeWithoutExploration(ctx context.Context, m *C.Metadata, key, domain string, ps []C.Proxy) (C.Conn, error) {
	previous, hasBest := s.routeTable.GetBestProxy(key, domain)
	if hasBest {
		for _, p := range ps {
			if p.Name() == previous && p.AliveForTestUrl(s.testUrl) {
				c, e := s.serialTcpConn(ctx, m, key, domain, ps)
				if c != nil || e != nil {
					return c, e
				}
			}
		}
	}
	// First business connection uses the existing ranking without a discovery batch.
	// Normal best-first/stale-rerank and its existing recovery remain intact.
	ranked := s.rankCandidates(key, domain, ps, nil)
	var last error
	for _, p := range ranked {
		release := s.reserveBusinessNode(key, domain, p.Name())
		conn, err := s.dialBusinessRoute(ctx, m, key, domain, p, previous, false)
		if err == nil {
			return &explorationReservationConn{Conn: conn, release: release}, nil
		}
		release()
		last = err
		if ctx.Err() != nil || tunnel.ShouldStopRetry(err) {
			return nil, err
		}
	}
	if last == nil {
		last = errors.New("no ranked business route candidates")
	}
	return nil, last
}

func (s *Smart) serialTcpConn(ctx context.Context, metadata *C.Metadata, key, domain string, proxies []C.Proxy) (C.Conn, error) {
	ordered, incumbent := s.routeOrder(key, domain, proxies)
	if len(ordered) == 0 {
		return nil, nil
	}
	if incumbent != "" && ordered[0].Name() != incumbent {
		// The challenger already clears the promotion margin on recorded
		// evidence. It leads this race with the incumbent as fallback, and the
		// Best label moves only when its served connection confirms the gain.
		log.Debugln("[SmartTrace] challenger-leads root=%s bucket=%s best=%s first=%s", key, domain, incumbent, ordered[0].Name())
		return s.raceAndWrapPolicy(ctx, metadata, key, domain, ordered, smartFirstDialWindow, nil, incumbent, ordered[0].Name())
	}
	// The leader dials alone for a fixed window; the remaining candidates then
	// join as a staggered fallback race. The leader stays in flight and can
	// still win after the fallback has started.
	raceCtx, finishRace, trackErr := s.raceCoordinator.TrackRace(ctx)
	if trackErr != nil {
		return nil, trackErr
	}
	var drainWG sync.WaitGroup
	conn, err := s.raceAndWrapPolicy(raceCtx, metadata, key, domain, ordered, smartFirstDialWindow, &drainWG, incumbent, "")
	// raceAndWrapPolicy registers any asynchronous loser drain before it
	// returns. Keep the coordinator registration alive until that local drain
	// settles, then release its context and WaitGroup slot.
	go func() {
		drainWG.Wait()
		finishRace()
	}()
	return conn, err
}

// routeOrder is the single ordering used by the route actuator and Unwrap.
// The incumbent leads unless the top-ranked challenger clears the promotion
// margin, so hysteresis applies where traffic is decided and not only to the
// Best label. Without an alive incumbent the plain score ranking is used.
func (s *Smart) routeOrder(key, domain string, proxies []C.Proxy) ([]C.Proxy, string) {
	ranked := s.rankCandidates(key, domain, proxies, nil)
	name, ok := s.routeTable.GetBestProxy(key, domain)
	if !ok {
		return ranked, ""
	}
	var incumbent C.Proxy
	for _, p := range proxies {
		if p.Name() == name && p.AliveForTestUrl(s.testUrl) {
			incumbent = p
			break
		}
	}
	if incumbent == nil {
		return ranked, ""
	}
	// RankByScore credits a measured speed one-sidedly, so the incumbent can
	// rank first while a node with only first-read evidence (a shadow probe)
	// clears the comparable margin. Consult the margin for every ranked
	// challenger; the first that clears it leads.
	// Without first-read evidence the incumbent has nothing to compare, so only
	// the top-ranked node is considered, as before.
	consider := ranked
	if !s.routeTable.ProxyHasTTFBSample(key, domain, name) && len(ranked) > 1 {
		consider = ranked[:1]
	}
	for i, p := range consider {
		if p.Name() != name && s.routeTable.ChallengerClearsMargin(key, domain, name, p.Name()) {
			ordered := make([]C.Proxy, 0, len(ranked))
			ordered = append(ordered, p)
			ordered = append(ordered, ranked[:i]...)
			ordered = append(ordered, ranked[i+1:]...)
			return ordered, name
		}
	}
	ordered := make([]C.Proxy, 0, len(ranked)+1)
	ordered = append(ordered, incumbent)
	for _, p := range ranked {
		if p.Name() != name {
			ordered = append(ordered, p)
		}
	}
	return ordered, name
}

// rankCandidates filters proxies to alive ones (excluding best when given),
// refreshes their scores, and returns the score-ranked order with best (if any)
// anchored first.
func (s *Smart) rankCandidates(key, domain string, proxies []C.Proxy, best C.Proxy) []C.Proxy {
	over := make([]string, 0, len(proxies))
	proxyMap := make(map[string]C.Proxy, len(proxies))
	for _, p := range proxies {
		if best != nil && p.Name() == best.Name() {
			continue
		}
		if p.AliveForTestUrl(s.testUrl) {
			over = append(over, p.Name())
			proxyMap[p.Name()] = p
		}
	}
	if best != nil {
		proxyMap[best.Name()] = best
	}

	// Refresh with best included so its score stays current for the race, but
	// rank only the non-best proxies — best is already anchored at the front.
	refresh := over
	if best != nil {
		refresh = append(append([]string{}, over...), best.Name())
	}
	s.routeTable.RefreshScores(key, domain, refresh)
	ranked := s.routeTable.RankByScore(over, func(proxyName string) uint16 {
		if p, ok := proxyMap[proxyName]; ok {
			return p.LastDelayForTestUrl(s.testUrl)
		}
		return 0xffff
	}, key, domain)

	if best != nil {
		return append([]C.Proxy{best}, orderByNamesFrom(ranked, proxyMap)...)
	}
	return orderByNamesFrom(ranked, proxyMap)
}

// raceAndWrapPolicy runs a staggered race over ordered and wraps the winner.
// firstStagger is the gap before the 2nd candidate (ordered[0] is dialed
// immediately); later candidates follow at smartTCPFallbackStagger. wg != nil
// makes loser draining asynchronous so the caller returns the winner
// immediately while late successful losers still sample latency in the
// background. A non-empty challenger marks a trial that must not move Best at
// dial time.
func (s *Smart) raceAndWrapPolicy(ctx context.Context, metadata *C.Metadata, key, domain string,
	ordered []C.Proxy, firstStagger time.Duration, wg *sync.WaitGroup, bestName, challenger string) (C.Conn, error) {
	winner, conn, connectTime, err := raceStaggered(ctx, ordered, wg, firstStagger,
		// Race dials go through dialTCP, which records a genuine dial failure
		// as pending evidence.
		func(dialCtx context.Context, proxy C.Proxy) (C.Conn, int64, error) {
			return s.dialTCP(dialCtx, proxy, metadata, key)
		},
		// onConnect: successful dials (winner + late successful losers) each
		// contribute a latency sample when they opened a new connection.
		func(proxyName string, conn C.Conn, connectTime int64) {
			s.recordDialLatency(key, domain, proxyName, conn, connectTime)
		},
		// onFail: dialTCP already handles pending failure evidence, so
		// the race has nothing to add for failures.
		nil,
		// onWinner: a fallback that beats a slow incumbent becomes Best at once.
		// A challenger-led race keeps the incumbent until the served connection
		// confirms the gain at close.
		func(proxy C.Proxy, connectTime int64) {
			tag := staggerTag(ordered, proxy.Name(), bestName)
			log.Infoln("[Smart] route root=%s bucket=%s routed via %s (%dms, %s)", key, domain, proxy.Name(), connectTime, tag)
			s.routeTable.IncrementUseCount(key, domain, proxy.Name())
			if bestName != "" && (challenger != "" || proxy.Name() == bestName) {
				s.routeTable.SetTCPProbed(key, domain)
			} else if bestName != "" {
				s.routeTable.PromoteTCPBestAfterFallback(key, domain, bestName, proxy.Name())
			} else {
				s.routeTable.SetBestProxyAndTCPProbed(key, domain, proxy.Name())
			}
		},
	)
	if err != nil {
		return nil, err
	}
	if conn == nil {
		return nil, nil
	}
	return s.wrapTCPConnWithExploration(conn, winner, metadata, connectTime, bestName, challenger), nil
}

// staggerTag identifies the winner by its position in this race. When a best
// proxy is present it is named Best and excluded from the stagger numbering;
// otherwise numbering starts at the first candidate.
func staggerTag(ordered []C.Proxy, winnerName, bestName string) string {
	if bestName != "" && winnerName == bestName {
		return smartBestTag
	}
	ordinal := 0
	for _, proxy := range ordered {
		if bestName != "" && proxy.Name() == bestName {
			continue
		}
		ordinal++
		if proxy.Name() == winnerName {
			return fmt.Sprintf("Stagger#%d", ordinal)
		}
	}
	return "Stagger#unknown"
}

func raceStaggered(ctx context.Context, ordered []C.Proxy, wg *sync.WaitGroup,
	firstStagger time.Duration,
	dial func(context.Context, C.Proxy) (C.Conn, int64, error),
	onConnect func(proxyName string, conn C.Conn, connectTime int64),
	onFail func(proxy C.Proxy, err error),
	onWinner func(proxy C.Proxy, connectTime int64),
) (C.Proxy, C.Conn, int64, error) {
	if len(ordered) == 0 {
		return nil, nil, 0, nil
	}

	raceCtx, cancelRace := context.WithCancel(ctx)

	// keepLosersAlive lets an asynchronous fallback race finish
	// in-flight loser dials so their connectTime is sampled (see stopAndDrain).
	keepLosersAlive := false
	defer func() {
		if !keepLosersAlive {
			cancelRace()
		}
	}()

	results := make(chan dialResult, len(ordered))
	var workers sync.WaitGroup
	launched, received := 0, 0
	// firstFailed: the leading candidate failed inside its head-start window —
	// collapse it and dial the next candidate immediately.
	firstFailed := false

	launch := func(proxy C.Proxy) {
		launched++
		workers.Add(1)
		go func() {
			defer workers.Done()
			dialCtx, dialCancel := context.WithTimeout(raceCtx, C.DefaultTCPTimeout)
			conn, connectTime, err := dial(dialCtx, proxy)
			dialCancel()
			results <- dialResult{proxy: proxy, conn: conn, connectTime: connectTime, err: err}
		}()
	}

	// drain consumes n results, closing successful connections and feeding
	// onConnect.  It runs from the select-loop goroutine (sync drain) or the
	// stopAndDrain background goroutine (async discovery drain).
	drain := func(n int) {
		for i := 0; i < n; i++ {
			result := <-results
			if result.err == nil && result.conn != nil {
				onConnect(result.proxy.Name(), result.conn, result.connectTime)
				result.conn.Close()
			}
		}
	}

	// stopAndDrain cancels in-flight dials and clears the remaining results.
	// With wg nil it does so synchronously (deterministic, fallback).  With wg
	// set it hands the drain to a background goroutine so the caller can return
	// the winner immediately. On that path the goroutine
	// skips cancelRace until all losers finish, so late successful losers still
	// contribute a latency sample via onConnect before their conn is closed.
	stopAndDrain := func() {
		remaining := launched - received
		if wg == nil {
			cancelRace()
			drain(remaining)
			workers.Wait()
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Cancel raceCtx when the drain settles — even if drain or
			// workers.Wait panics, the deferred cancelRace fires so in-flight
			// dial contexts are never leaked.
			defer cancelRace()
			drain(remaining)
			workers.Wait()
		}()
	}

	launch(ordered[0])
	next := 1
	var timer *time.Timer
	var timerC <-chan time.Time
	if next < len(ordered) {
		timer = time.NewTimer(firstStagger)
		timerC = timer.C
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for received < launched || next < len(ordered) {
		select {
		case result := <-results:
			received++
			if result.err == nil && result.conn == nil {
				result.err = errors.New("proxy dial returned nil connection without error")
			}
			if result.err == nil {
				onConnect(result.proxy.Name(), result.conn, result.connectTime)
				if onWinner != nil {
					onWinner(result.proxy, result.connectTime)
				}
				// Winner found: on the async discovery path let the in-flight
				// losers finish dialing so their connectTime is sampled, then
				// hand them to the background drain goroutine.  The deferred
				// cancelRace is skipped (keepLosersAlive) and the goroutine
				// cancels after all losers settle.
				if wg != nil {
					keepLosersAlive = true
				}
				stopAndDrain()
				return result.proxy, result.conn, result.connectTime, nil
			}
			if onFail != nil {
				onFail(result.proxy, result.err)
			}
			if tunnel.ShouldStopRetry(result.err) {
				stopAndDrain()
				return nil, nil, 0, result.err
			}
			// Collapse the head-start if the first candidate failed early, so
			// fallback starts immediately instead of waiting for the full
			// fixed window.
			if !firstFailed && result.proxy == ordered[0] && next < len(ordered) {
				firstFailed = true
				if timer != nil {
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
				}
				timerC = nil
				launch(ordered[next])
				next++
				if next < len(ordered) {
					timer = time.NewTimer(smartTCPFallbackStagger)
					timerC = timer.C
				}
			}
		case <-timerC:
			launch(ordered[next])
			next++
			if next < len(ordered) {
				timer.Reset(smartTCPFallbackStagger)
			} else {
				timerC = nil
			}
		case <-ctx.Done():
			stopAndDrain()
			return nil, nil, 0, ctx.Err()
		}
	}

	return nil, nil, 0, nil
}

var errSmartAccessTrial = errors.New("smart access trial is unavailable")

// dialTCP dials a known proxy and holds a dial failure for confirmation by a later different-node success.
func (s *Smart) dialTCP(ctx context.Context, proxy C.Proxy, metadata *C.Metadata, key string) (C.Conn, int64, error) {
	if ctx.Err() != nil {
		return nil, 0, ctx.Err()
	}
	if !s.admitAccessTrial(metadata, proxy.Name()) {
		return nil, 0, errSmartAccessTrial
	}
	dialCtx, timer := dialer.WithConnTimer(ctx)
	start := time.Now()
	conn, err := proxy.DialContext(dialCtx, metadata)
	connectTime := time.Since(start).Milliseconds()
	if connectTime < 1 {
		connectTime = 1
	}

	if err == nil && conn == nil {
		err = errors.New("proxy dial returned nil connection without error")
	}
	if err != nil {
		if errors.Is(err, iface.ErrIfaceNotFound) {
			log.Debugln("[Smart] route root=%s dial %s failed after %dms: local interface failure: %v",
				key, proxy.Name(), connectTime, err)
			return nil, connectTime, err
		}
		log.Debugln("[Smart] route root=%s dial %s failed after %dms: %v",
			key, proxy.Name(), connectTime, err)
		if !tunnel.ShouldStopRetry(err) && !errors.Is(err, context.Canceled) {
			s.deferFailure(key, routeDomain(metadata), proxy.Name(), false, 1.0)
		}
		return nil, connectTime, err
	}

	s.confirmFailures(proxy.Name())

	// Carry the raw TCP-connect-to-proxy-server duration on the connection so
	// wrapTCPConn can log it alongside latency and TTFB.
	if conn != nil {
		conn = &tcpTimingConn{Conn: conn, tcpConnectTime: timer.Duration(), dialStarted: start}
	}

	return conn, connectTime, nil
}

// recordDialLatency records a dial as client-to-proxy latency only when the
// dial opened a new TCP connection to the node. A multiplexing protocol
// (AnyTLS, smux, ...) that opens a stream on an idle session returns in about
// 1 ms without touching the network; that measures nothing about the path to
// the node. QUIC-based nodes connect over UDP and never fill the TCP timer, so
// they contribute no dial latency either.
// It reports whether the sample was recorded.
func (s *Smart) recordDialLatency(key, domain, proxy string, conn C.Conn, latency int64) bool {
	if tc, ok := conn.(*tcpTimingConn); ok && tc.tcpConnectTime <= 0 {
		return false
	}
	s.routeTable.UpdateLatency(key, domain, proxy, latency)
	return true
}

// dialAndWrap dials a known proxy and wraps the connection for metrics collection.
func (s *Smart) dialAndWrap(ctx context.Context, proxy C.Proxy, metadata *C.Metadata, key, domain string) (C.Conn, error) {
	conn, connectTime, err := s.dialTCP(ctx, proxy, metadata, key)
	if err != nil {
		return nil, err
	}

	// A manual selection still contributes real measurements, but it is the
	// user's choice, not a learned best, so it never writes the route's Best.
	s.recordDialLatency(key, domain, proxy.Name(), conn, connectTime)
	s.routeTable.IncrementUseCount(key, domain, proxy.Name())

	return s.wrapTCPConn(conn, proxy, metadata, connectTime), nil
}

func (s *Smart) dialBusinessRoute(ctx context.Context, m *C.Metadata, key, domain string, p C.Proxy, incumbent string, trial bool) (C.Conn, error) {
	conn, latency, err := s.dialTCP(ctx, p, m, key)
	if err != nil {
		return nil, err
	}
	s.recordDialLatency(key, domain, p.Name(), conn, latency)
	s.routeTable.IncrementUseCount(key, domain, p.Name())
	if !trial || incumbent == "" {
		s.routeTable.PromoteTCPBestAfterFallback(key, domain, incumbent, p.Name())
	}
	s.routeTable.SetTCPProbed(key, domain)
	if trial {
		return s.wrapTCPConnWithExploration(conn, p, m, latency, incumbent, p.Name()), nil
	}
	return s.wrapTCPConn(conn, p, m, latency), nil
}

func namesOf(ps []C.Proxy) []string {
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = p.Name()
	}
	return out
}

func orderByNames(ps []C.Proxy, names []string) []C.Proxy {
	byName := make(map[string]C.Proxy, len(ps))
	for _, p := range ps {
		byName[p.Name()] = p
	}
	return orderByNamesFrom(names, byName)
}

// lastDelayOf returns a health-check latency lookup over proxies, returning
// 0xffff for names not in the set.
func (s *Smart) lastDelayOf(proxies []C.Proxy) func(string) uint16 {
	byName := make(map[string]C.Proxy, len(proxies))
	for _, p := range proxies {
		byName[p.Name()] = p
	}
	return func(name string) uint16 {
		if p, ok := byName[name]; ok {
			return p.LastDelayForTestUrl(s.testUrl)
		}
		return 0xffff
	}
}

// orderByNamesFrom reorders names using a prebuilt name→proxy map.
func orderByNamesFrom(names []string, byName map[string]C.Proxy) []C.Proxy {
	out := make([]C.Proxy, 0, len(names))
	for _, name := range names {
		if p, ok := byName[name]; ok {
			out = append(out, p)
		}
	}
	return out
}

// tcpTimingConn carries the raw TCP-connect-to-proxy-server duration measured by
// the dialer on the returned connection, so wrapTCPConn can log it alongside the
// full dial latency and TTFB without threading it through the race plumbing.
type tcpTimingConn struct {
	C.Conn
	tcpConnectTime time.Duration
	dialStarted    time.Time
}

// Upstream exposes the wrapped connection so common.Cast (and thus N.NeedHandshake)
// can still unwrap through this wrapper to the underlying conn.
func (t *tcpTimingConn) Upstream() any { return t.Conn }

// wrapTCPConn wraps a TCP connection with close-callbacks that collect pkg_loss
// and speed, and penalize RST / early-death failures.  Latency (dial connectTime)
// is recorded at dial time by the callers, not here.
func (s *Smart) wrapTCPConn(c C.Conn, proxy C.Proxy, metadata *C.Metadata, connectTime int64) C.Conn {
	return s.wrapTCPConnWithExploration(c, proxy, metadata, connectTime, "", "")
}

func (s *Smart) wrapTCPConnWithExploration(c C.Conn, proxy C.Proxy, metadata *C.Metadata, connectTime int64, incumbent, challenger string) C.Conn {
	if s.exitWatch != nil && metadata.RoutingHost() != "" && metadata.DstPort == 443 && metadata.Type != C.INNER && s.selected == "" {
		s.exitWatch.MaybeProbe(s.ctx, proxy)
	}
	key := routeKey(metadata)
	domain := routeDomain(metadata)

	// The raw TCP-connect-to-proxy-server duration is attached to the connection
	// by dialTCP; surface it for the establishment log.
	var tcpConnectTime time.Duration
	var dialStarted time.Time
	if tc, ok := c.(*tcpTimingConn); ok {
		tcpConnectTime, dialStarted = tc.tcpConnectTime, tc.dialStarted
	}

	c.AppendToChains(s)

	exploration := challenger != "" && proxy.Name() != incumbent
	sampled := s.sampleConnection() || challenger != ""
	connectionID := uint64(smartDoubtConnectionID.Add(1))
	doubtBaseline := s.routeTable.CurrentDoubt(key, domain, time.Now())
	start := time.Now()
	var firstReadErr atomic.TypedValue[error]
	var firstReadLatency atomic.Int64
	var firstReadObserved atomic.Bool
	var firstWriteElapsed atomic.Int64
	var closing atomic.Bool
	needsHandshake := N.NeedHandshake(c)
	shadow := s.shadowEligible(metadata)
	c = callback.NewFirstWriteDataCallBackConn(c, func(b []byte) {
		if shadow && replaySafeClientHello(b) {
			s.startShadowProbes(metadata, key, domain, proxy.Name(), append([]byte(nil), b...))
		}
	}, func(err error) {
		if err == nil {
			firstWriteElapsed.Store(int64(time.Since(start)) + 1)
		} else if needsHandshake {
			firstReadErr.Store(err)
		}
	})

	c = callback.NewFirstReadCallBackConn(c, func(n int, err error) {
		firstReadObserved.Store(true)
		if closing.Load() || s.ignoreFirstReadFailure(err) {
			return
		}
		if n <= 0 {
			if s.nodeBlocked(targetHost(metadata), proxy.Name()) {
				return
			}
			// Failed first reads are reliability evidence, not TTFB samples.
			// Hold for confirmation; close must not count this failure again.
			penalty := 0.8
			if errors.Is(err, syscall.ECONNRESET) {
				penalty = 0.4
			}
			s.deferFailure(key, domain, proxy.Name(), false, penalty)
			s.trace.update(func(data *smartTraceSummary) { data.failures++ })
			log.Debugln("[Smart] first-read-failed root=%s bucket=%s proxy=%s elapsed=%dms penalty=%.1f err=%v",
				key, domain, proxy.Name(), connectTime+time.Since(start).Milliseconds(), penalty, err)
			return
		}
		// TTFB is end-to-end from dial start: connectTime covers dial →
		// handshake-done, and time.Since(start) the remainder until the first
		// byte arrives from the target.
		ttfb := connectTime + time.Since(start).Milliseconds()
		if ttfb < 1 {
			ttfb = 1
		}
		firstReadLatency.Store(ttfb)
		if !dialStarted.IsZero() {
			s.confirmStalled(targetHost(metadata), proxy.Name(), dialStarted, time.Now())
		}
		s.trace.update(func(data *smartTraceSummary) { data.ttfbMS = append(data.ttfbMS, ttfb) })
		log.Infoln("[Smart] established root=%s bucket=%s proxy=%s latency=%dms tcp_connect=%dms ttfb=%dms",
			key, domain, proxy.Name(), connectTime, tcpConnectTime.Milliseconds(), ttfb)
		if s.nodeBlocked(targetHost(metadata), proxy.Name()) {
			return
		}
		baseline, baselineOK := s.explorationBaseline(key, domain, incumbent, challenger)
		if sampled {
			if exploration {
				s.routeTable.UpdateExplorationTTFB(key, domain, proxy.Name(), ttfb)
			} else {
				s.routeTable.UpdateTTFB(key, domain, proxy.Name(), ttfb)
			}
			if s.routeTable.ObserveDoubt(key, domain, proxy.Name(), float64(ttfb), connectionID, false, time.Now()) {
				s.disableDoubtNode(metadata, proxy.Name())
				s.trace.update(func(data *smartTraceSummary) { data.doubt++ })
				log.Infoln("[SmartDoubt] raised bucket=%s proxy=%s reason=ttfb actual=%dms", domain, proxy.Name(), ttfb)
			}
		}
		// Keep exploration cost learning; promotion waits for close and compares
		// the updated challenger history with incumbent history.
		if baselineOK {
			s.routeTable.UpdateExplorationRegret(key, domain, challenger, float64(ttfb)-baseline.Mean)
		}

	})

	return &smartCloseConn{Conn: c, onClose: func() {
		// Ignore a first read released by our own close.
		closing.Store(true)
		firstRead := firstReadLatency.Load()
		readErr := firstReadErr.Load()

		// Submit one speed observation per completed connection, using the
		// existing tracker rather than adding an observer to the relay path.
		scoreSample := smart.ConnectionScoreSample{TTFB: firstRead}
		tracker := statistic.DefaultManager.Get(metadata.UUID)
		var speed int64
		// Summary metrics observe every served connection, independently of the
		// routing sample rate. Keep the same max(upload, download) speed unit
		// used for scoring, without borrowing the proxy's EMA.
		if tracker != nil {
			info := tracker.Info()
			speed = info.MaxUploadRate.Load()
			if download := info.MaxDownloadRate.Load(); download > speed {
				speed = download
			}
			if speed > 0 {
				s.trace.update(func(data *smartTraceSummary) { data.speedBPS = append(data.speedBPS, speed) })
			}
		}
		if sampled && tracker != nil && !s.nodeBlocked(targetHost(metadata), proxy.Name()) {
			info := tracker.Info()
			scoreSample.Speed = float64(speed)
			scoreSample.HasSpeed = speed > 0
			if speed > 0 {
				if exploration {
					s.routeTable.UpdateExplorationSpeed(key, domain, proxy.Name(), float64(speed))
				} else {
					s.routeTable.UpdateSpeed(key, domain, proxy.Name(), float64(speed))
				}
				log.Debugln("[SmartTrace] close-speed root=%s bucket=%s proxy=%s speed=%dB/s", key, domain, proxy.Name(), speed)
			}
			if info.DownloadTotal.Load() >= smart.BulkTransferBytes {
				s.routeTable.NoteBulkTransfer(key, domain)
			}

			if trackerConn, ok := tracker.(net.Conn); ok {
				if window, source := s.lossSampler.Sample(trackerConn); window != nil {
					lossRate := window.LossRate()
					scoreSample.PkgLoss, scoreSample.HasPkgLoss = lossRate, true
					var lossEMA float64
					if exploration {
						lossEMA = s.routeTable.UpdateExplorationPkgLoss(key, domain, proxy.Name(), lossRate)
					} else {
						lossEMA = s.routeTable.UpdatePkgLoss(key, domain, proxy.Name(), lossRate)
					}
					if lossRate >= 0.10 || (lossRate >= 0.05 && lossEMA >= 0.05) {
						s.noteHighRetransmission(targetHost(metadata), proxy.Name(), source, time.Now())
					}
				}
			}
			// A completed transfer contributes one download observation. Tiny
			// responses remain unknown; upload speed never validates downloads.
			if download := info.MaxDownloadRate.Load(); download > 0 && info.DownloadTotal.Load() >= smartDownloadSampleBytes {
				if s.routeTable.ObserveDoubt(key, domain, proxy.Name(), float64(download), connectionID, true, time.Now()) {
					s.disableDoubtNode(metadata, proxy.Name())
					s.trace.update(func(data *smartTraceSummary) { data.doubt++ })
					log.Infoln("[SmartDoubt] raised bucket=%s proxy=%s reason=download actual=%dB/s", domain, proxy.Name(), download)
				}

			}

		}

		if sampled && challenger != "" && incumbent != "" && proxy.Name() != incumbent && (s.ctx == nil || s.ctx.Err() == nil) && !s.nodeBlocked(targetHost(metadata), proxy.Name()) {
			candidateScore, bestScore, promoted := s.routeTable.PromoteConnectionScore(key, domain, incumbent, proxy.Name(), doubtBaseline.Generation, scoreSample)
			log.Infoln("[SmartScore] bucket=%s challenger=%s incumbent=%s ttfb=%d speed=%.0f has_speed=%t has_loss=%t candidate_score=%.6f best_score=%.6f promoted=%t", domain, proxy.Name(), incumbent, firstRead, scoreSample.Speed, scoreSample.HasSpeed, scoreSample.HasPkgLoss, candidateScore, bestScore, promoted)
		}

		// A terminal first read has already been classified above. Only a
		// handshake-write failure without a first read remains to classify.
		if !firstReadObserved.Load() && !s.ignoreFirstReadFailure(readErr) && !s.nodeBlocked(targetHost(metadata), proxy.Name()) {
			if readErr != nil {
				s.trace.update(func(data *smartTraceSummary) { data.failures++ })
			}
			s.checkResetByPeer(key, domain, proxy.Name(), readErr)
			s.checkEarlyDeath(key, domain, proxy.Name(), readErr, firstRead, tracker)
		}

		firstWrite := firstWriteElapsed.Load()
		if tracker != nil && metadata.Type != C.INNER && s.store != nil && s.selected == "" &&
			(s.ctx == nil || s.ctx.Err() == nil) && firstRead == 0 && firstWrite > 0 &&
			time.Since(start)-time.Duration(firstWrite-1) >= smartStalledDuration &&
			(metadata.Host == "" || metadata.DstPort == 443) && !s.nodeBlocked(targetHost(metadata), proxy.Name()) {
			info := tracker.Info()
			if info.UploadTotal.Load() > 0 && info.DownloadTotal.Load() == 0 {
				s.pendingFailureAt(smartPendingFailure{key: key, domain: targetHost(metadata), proxy: proxy.Name(), stalled: true}, time.Now())
			}
		}

		if tracker != nil && smart.ResponseProbeEligible(metadata, float64(tracker.Info().DownloadTotal.Load())/1024/1024, false) {
			s.probeAfterClose(metadata, proxy)
		}
	}}
}

// Explicit cancellation, local socket closure, and group shutdown are lifecycle
// events. Deadlines alone remain real failures when the first read has no data.
func (s *Smart) ignoreFirstReadFailure(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed) || s.ctx != nil && s.ctx.Err() != nil
}

// checkResetByPeer penalizes a proxy when a connection was aborted with a TCP RST
func (s *Smart) checkResetByPeer(key, domain, proxyName string, readErr error) {
	if readErr == nil || !errors.Is(readErr, syscall.ECONNRESET) {
		return
	}
	s.deferFailure(key, domain, proxyName, false, 0.4)
	log.Debugln("[Smart] RST pending-failure root=%s proxy=%s err=%v", key, proxyName, readErr)
}

// checkEarlyDeath penalizes a proxy when a connection failed before its first
// byte ever arrived and never completed a bidirectional flow.
func (s *Smart) checkEarlyDeath(key, domain, proxyName string, readErr error, firstReadLatencyMs int64, tracker statistic.Tracker) {
	if readErr == nil || readErr == io.EOF {
		return
	}
	// don't double-count RST
	if errors.Is(readErr, syscall.ECONNRESET) {
		return
	}
	if firstReadLatencyMs >= smartEarlyDeathLatencyLimit.Milliseconds() {
		return
	}
	if tracker != nil {
		info := tracker.Info()
		if info.DownloadTotal.Load() > 0 {
			return
		}
	}
	s.deferFailure(key, domain, proxyName, false, 0.8)
	log.Debugln("[Smart] EARLY-DEATH pending-failure root=%s proxy=%s firstReadLat=%dms err=%v",
		key, proxyName, firstReadLatencyMs, readErr)
}

// udpRoute implements the UDP routing strategy.
// It tries the current best proxy first, then falls through to pre-rank order.
func (s *Smart) udpRoute(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	if !s.SupportUDP() {
		return nil, errors.New("UDP not supported")
	}

	key := routeKey(metadata)
	domain := routeDomain(metadata)
	proxies := s.GetProxies(true)

	// If manually selected, use that proxy
	if s.selected != "" {
		for _, p := range proxies {
			if p.Name() == s.selected && p.SupportUDP() {
				dialCtx, dialCancel := context.WithTimeout(ctx, C.DefaultUDPTimeout)
				defer dialCancel()
				return s.dialUDPAndWrap(dialCtx, p, metadata, key, domain, true)
			}
		}
		return nil, errors.New("selected proxy not found or does not support UDP")
	}

	proxies = s.responseCandidates(metadata, proxies, true)
	if len(proxies) == 0 {
		return nil, errors.New("no accessible proxies for target")
	}

	// Filter to UDP-capable, alive proxies
	udpProxies := make([]C.Proxy, 0, len(proxies))
	for _, p := range proxies {
		if p.SupportUDP() && p.AliveForTestUrl(s.testUrl) {
			udpProxies = append(udpProxies, p)
		}
	}
	if len(udpProxies) == 0 {
		// TCP health recovery is group-wide. Unsupported UDP alone must not
		// trigger retries while the group has healthy nodes.
		if !s.hasHealthyProxy() {
			if err := s.waitForHealthRecovery(ctx); err != nil {
				return nil, err
			}
			for _, p := range s.responseCandidates(metadata, s.GetProxies(true), true) {
				if p.SupportUDP() && p.AliveForTestUrl(s.testUrl) {
					udpProxies = append(udpProxies, p)
				}
			}
		}
		if len(udpProxies) == 0 {
			return nil, errors.New("no UDP-capable proxies available")
		}
	}

	// Try fresh best proxy first
	failedBest := ""
	if bestName, ok := s.routeTable.GetUDPBestProxyIfFresh(key, domain, smartUDPBestFreshness); ok {
		for _, p := range udpProxies {
			if p.Name() == bestName {
				dialCtx, dialCancel := context.WithTimeout(ctx, C.DefaultUDPTimeout)
				pc, err := s.dialUDPAndWrap(dialCtx, p, metadata, key, domain, false)
				dialCancel()
				if err == nil {
					return pc, nil
				}
				if tunnel.ShouldStopRetry(err) {
					return nil, err
				}
				if errors.Is(err, iface.ErrIfaceNotFound) {
					log.Debugln("[Smart] UDP route root=%s bucket=%s proxy=%s local interface failure: %v",
						key, domain, bestName, err)
				} else if !errors.Is(err, errSmartAccessTrial) {
					s.deferFailure(key, domain, bestName, true, 1.0)
				}
				failedBest = bestName
				break
			}
		}
	}

	// Rank remaining by TCP dial latency to the proxy (URL-test delay when
	// absent). UDP has no quality samples of its own; a TCP-written TTFB must
	// not gate UDP candidates, otherwise a row with any TCP TTFB sample could
	// drop every UDP-capable proxy and leave none to try.
	names := namesOf(udpProxies)
	ranked := s.routeTable.PreRankLatency(names, s.lastDelayOf(proxies), key, domain)

	ordered := orderByNames(udpProxies, ranked)

	// Serial try
	var lastErr error
	for _, p := range ordered {
		if p.Name() == failedBest {
			continue
		}
		dialCtx, dialCancel := context.WithTimeout(ctx, C.DefaultUDPTimeout)
		pc, err := s.dialUDPAndWrap(dialCtx, p, metadata, key, domain, true)
		dialCancel()
		if err == nil {
			return pc, nil
		}
		lastErr = err
		if tunnel.ShouldStopRetry(err) {
			return nil, err
		}
	}

	return nil, lastErr
}

// dialUDPAndWrap dials a UDP proxy and records it as the route's UDP best.
func (s *Smart) dialUDPAndWrap(ctx context.Context, proxy C.Proxy, metadata *C.Metadata, key, domain string, evaluated bool) (C.PacketConn, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if !s.admitAccessTrial(metadata, proxy.Name()) {
		return nil, errSmartAccessTrial
	}
	pc, err := proxy.ListenPacketContext(ctx, metadata)
	if err == nil && pc == nil {
		err = errors.New("proxy packet listen returned nil connection without error")
	}
	if err != nil {
		return nil, err
	}

	// Creating a PacketConn is usually local socket setup and proves no path
	// to the target. Record only the UDP best; TCP latency and failure state
	// belong to TCP evidence.
	s.routeTable.SetUDPBestProxy(key, domain, proxy.Name(), evaluated)

	return s.wrapUDPConn(pc, proxy, metadata), nil
}

// wrapUDPConn wraps a UDP packet connection. UDP has no quality feedback.
func (s *Smart) wrapUDPConn(pc C.PacketConn, proxy C.Proxy, metadata *C.Metadata) C.PacketConn {
	pc.AppendToChains(s)
	return pc
}

// dialResult is shared by the normal staggered fallback race.
type dialResult struct {
	proxy       C.Proxy
	conn        C.Conn
	connectTime int64
	err         error
}
