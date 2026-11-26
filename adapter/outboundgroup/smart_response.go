package outboundgroup

// HTTP answer probes and host recovery ported from Alpha. Beta keeps its route
// scoring and exploration, and does not close existing flows after a refusal.
import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/samber/lo"
)

const blockCodeAnswer = 2
const responseParallelDials = 5

func (s *Smart) markNodeFailure(metadata *C.Metadata, proxyName string, isDegraded bool, blockCode int64, ttl time.Duration) {
	s.store.UpdateHostStatus(s.Name(), s.configName, targetHost(metadata), metadata, proxyName,
		s.maxFailedTimes, s.maxFailedTimes, isDegraded, true, blockCode, ttl)
}

func (s *Smart) applyNodeAnswer(metadata *C.Metadata, proxy C.Proxy, verdict smart.Verdict) {
	node := proxy.Name()
	switch verdict.Action {
	case smart.VerdictReachable:
		s.markNodeFailure(metadata, node, false, 0, 0)
	case smart.VerdictRecord:
		s.markNodeFailure(metadata, node, true, blockCodeAnswer, verdict.TTL)
		s.trace.update(func(data *smartTraceSummary) { data.avoid++ })
	}
	if verdict.ControlSuccess || (verdict.Action == smart.VerdictRecord && smart.RegionEvidence(verdict.Reason)) {
		host := targetHost(metadata)
		s.domainAvoid.Observe(host, node, verdict.ControlSuccess, time.Now())
		if s.exitWatch != nil {
			s.exitWatch.ObserveTarget(s.ctx, proxy, host, metadata.Host, verdict.ControlSuccess)
		}
	}
}

func (s *Smart) checkHostStatus() {
	if s.store == nil || s.selected != "" {
		return
	}
	proxies := s.GetProxies(false)
	proxyMap := make(map[string]C.Proxy, len(proxies))
	for _, p := range proxies {
		proxyMap[p.Name()] = p
	}

	toCheck, err := s.store.CheckHostStatus(s.Name(), s.configName, s.maxFailedTimes)
	if err != nil {
		return
	}

	type checkItem struct {
		wildcardTarget string
		nodeName       string
		host           string
	}

	var items []checkItem
	for wildcardTarget, nodeMap := range toCheck {
		for nodeName, host := range nodeMap {
			items = append(items, checkItem{wildcardTarget, nodeName, host})
		}
	}

	var toProbe []checkItem
	now := time.Now()
	for _, it := range items {
		if s.probeThrottle.Blind(it.wildcardTarget, now) {
			continue
		}
		if rand.Float64() < 0.5 {
			toProbe = append(toProbe, it)
		}
	}
	if len(toProbe) == 0 {
		return
	}

	jobs := make(chan checkItem)
	var wg sync.WaitGroup
	for i := 0; i < responseParallelDials; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := range jobs {
				select {
				case <-s.ctx.Done():
					return
				default:
				}
				p, ok := proxyMap[it.nodeName]
				if !ok {
					continue
				}
				target := smart.ResponseTargetFromRecord(it.host)
				now := time.Now()
				if !s.probeThrottle.AllowNode(it.wildcardTarget, it.nodeName, now) || !smart.AllowGlobalProbe(now) {
					continue
				}
				done, ok := smart.TryStartProbe()
				if !ok {
					continue
				}
				verdict := s.probeVerdict(p, target)
				done()
				if s.ctx.Err() != nil || s.selected != "" || !lo.ContainsBy(s.GetProxies(false), func(p C.Proxy) bool { return p.Name() == it.nodeName }) || !s.probeThrottle.AllowHostRecord(it.wildcardTarget, it.nodeName, verdict, time.Now()) {
					continue
				}
				s.applyNodeAnswer(target.Metadata(), p, verdict)
				switch verdict.Action {
				case smart.VerdictReachable:
					log.Debugln("[SmartProbe] Recheck Group: [%s] - Node: [%s] - Host: [%s] recovered [%s]", s.Name(), it.nodeName, it.host, verdict.Reason)
				case smart.VerdictRecord:
					log.Debugln("[SmartProbe] Recheck Group: [%s] - Node: [%s] - Host: [%s] avoided for [%s]: [%s]", s.Name(), it.nodeName, it.host, verdict.TTL, verdict.Reason)
				default:
					log.Debugln("[SmartProbe] Recheck Group: [%s] - Node: [%s] - Host: [%s] left unchanged [%s]", s.Name(), it.nodeName, it.host, verdict.Reason)
				}
			}
		}()
	}

sendLoop:
	for _, it := range toProbe {
		select {
		case jobs <- it:
		case <-s.ctx.Done():
			break sendLoop
		}
	}
	close(jobs)
	wg.Wait()
}

func (s *Smart) probeAfterClose(metadata *C.Metadata, proxy C.Proxy) {
	if s.store == nil || s.selected != "" {
		return
	}
	clone := metadata.Clone()
	target := smart.ResponseTarget(clone)
	host := targetHost(clone)
	now := time.Now()
	if !s.probeThrottle.AllowNode(host, proxy.Name(), now) {
		return
	}
	// a blind host is not probed until its window passes, then one probe decides its state
	if s.probeThrottle.Blind(host, now) {
		return
	}
	if !smart.AllowGlobalProbe(now) {
		return
	}
	s.responseMu.Lock()
	if s.responseClosed || (s.ctx != nil && s.ctx.Err() != nil) {
		s.responseMu.Unlock()
		return
	}
	done, ok := smart.TryStartProbe()
	if !ok {
		s.responseMu.Unlock()
		return
	}
	s.responseWG.Add(1)
	s.responseMu.Unlock()

	nodeName := proxy.Name()
	go func() {
		defer done()
		defer s.responseWG.Done()

		verdict := s.probeVerdict(proxy, target)
		if verdict.Action == smart.VerdictIgnore {
			log.Debugln("[SmartProbe] Probe Group: [%s] - Node: [%s] - Host: [%s] ignored answer [%s]", s.Name(), nodeName, target.Authority, verdict.Reason)
			return
		}
		if !s.probeThrottle.AllowHostRecord(host, nodeName, verdict, time.Now()) {
			log.Debugln("[SmartProbe] Probe Group: [%s] - Node: [%s] - Host: [%s] kept, no node reaches the host [%s]", s.Name(), nodeName, target.Authority, verdict.Reason)
			return
		}
		if (s.ctx != nil && s.ctx.Err() != nil) || s.selected != "" || !lo.ContainsBy(s.GetProxies(false), func(p C.Proxy) bool { return p.Name() == nodeName }) {
			return
		}
		if _, wtBlocked := s.store.GetHostStatus(s.Name(), s.configName, host, s.maxFailedTimes); wtBlocked {
			return
		}

		if verdict.Action == smart.VerdictReachable {
			s.applyNodeAnswer(clone, proxy, verdict)
			log.Debugln("[SmartProbe] Probe Group: [%s] - Node: [%s] - Host: [%s] recovered [%s]", s.Name(), nodeName, target.Authority, verdict.Reason)
			return
		}

		s.probeThrottle.NoteFailure(host, nodeName, time.Now())
		s.applyNodeAnswer(clone, proxy, verdict)
		log.Debugln("[SmartProbe] Probe Group: [%s] - Node: [%s] - Host: [%s] avoided for [%s]: [%s]", s.Name(), nodeName, target.Authority, verdict.TTL, verdict.Reason)
	}()
}

func (s *Smart) probeVerdict(proxy C.Proxy, target smart.ProbeTarget) smart.Verdict {
	prober, ok := proxy.(smart.StatusProber)
	if !ok {
		return smart.Verdict{Action: smart.VerdictIgnore, Reason: "no probe support"}
	}

	parent := s.ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, smart.ProbeTimeout)
	defer cancel()

	result, err := prober.StatusProbe(ctx, smart.ProbeURL(target.Authority), target.PinnedIP)
	if err != nil {
		return smart.ClassifyProbeError(err)
	}
	return smart.ClassifyResponse(result.StatusCode, result.Header, result.Body, time.Now())
}

func (s *Smart) responseCandidates(metadata *C.Metadata, proxies []C.Proxy, restore bool) []C.Proxy {
	if s.store == nil || s.selected != "" || metadata == nil {
		return proxies
	}
	target := targetHost(metadata)
	if restore && s.exitWatch != nil && s.exitWatch.Active() && metadata.Host != "" && !s.probeThrottle.Blind(target, time.Now()) {
		s.exitWatch.Backfill(s.ctx, target, proxies)
	}
	failed, blocked := s.store.GetHostStatus(s.Name(), s.configName, target, s.maxFailedTimes)
	if len(failed) == 0 {
		return s.accessCandidates(metadata, proxies)
	}
	available := make([]C.Proxy, 0, len(proxies))
	usable := false
	for _, p := range proxies {
		code := failed[p.Name()]
		if code == 0 || (blocked && code != 1) {
			available = append(available, p)
			usable = usable || (p.AliveForTestUrl(s.testUrl) && (metadata.NetWork != C.UDP || p.SupportUDP()))
		}
	}
	if !usable {
		eligible := make([]string, 0, len(proxies))
		for _, p := range proxies {
			if p.AliveForTestUrl(s.testUrl) && (metadata.NetWork != C.UDP || p.SupportUDP()) {
				eligible = append(eligible, p.Name())
			}
		}
		if restored := s.store.EarliestHostCandidate(s.Name(), s.configName, target, eligible, s.maxFailedTimes, restore); restored != "" {
			if !restore {
				for _, p := range proxies {
					if p.Name() == restored {
						return s.accessCandidates(metadata, []C.Proxy{p})
					}
				}
			}
			log.Infoln("[SmartProbe] Reopened earliest target exclusion group=%s target=%s proxy=%s", s.Name(), target, restored)
		}
		// Re-read even when this caller did not restore: a concurrent request
		// may have reopened the candidate while we were waiting for the lock.
		failed, blocked = s.store.GetHostStatus(s.Name(), s.configName, target, s.maxFailedTimes)
		available = available[:0]
		for _, p := range proxies {
			if code := failed[p.Name()]; code == 0 || (blocked && code != 1) {
				available = append(available, p)
			}
		}
	}
	return s.accessCandidates(metadata, available)
}

// Apply inferred access restrictions after the exact-host exclusions.
func (s *Smart) accessCandidates(metadata *C.Metadata, proxies []C.Proxy) []C.Proxy {
	now := time.Now()
	regionActive := s.exitWatch != nil && s.exitWatch.Active()
	if !regionActive && !s.domainAvoid.Active(now) {
		return proxies
	}
	target := targetHost(metadata)
	var available, deferred []C.Proxy
	healthy := false
	for _, p := range proxies {
		// A TCP-only node must not consume the UDP recovery lease.
		if metadata.NetWork == C.UDP && !p.SupportUDP() {
			continue
		}
		if regionActive {
			s.exitWatch.EnsureLoaded(p.Name())
		}
		if !s.domainAvoid.Admit(s.exitWatch, target, p.Name(), now, smart.ProbeTimeout, false, false) {
			deferred = append(deferred, p)
		} else {
			available = append(available, p)
			healthy = healthy || p.AliveForTestUrl(s.testUrl)
		}
	}
	if len(deferred) == 0 {
		return proxies
	}
	if !healthy {
		// Prefer a healthy deferred exit; retain health recovery when none are alive.
		hasHealthyDeferred := false
		for _, p := range deferred {
			hasHealthyDeferred = hasHealthyDeferred || p.AliveForTestUrl(s.testUrl)
		}
		for _, p := range deferred {
			if hasHealthyDeferred && !p.AliveForTestUrl(s.testUrl) {
				continue
			}
			if s.domainAvoid.Admit(s.exitWatch, target, p.Name(), now, smart.ProbeTimeout, true, false) {
				available = append(available, p)
				break
			}
		}
	}
	return available
}

func (s *Smart) admitAccessTrial(metadata *C.Metadata, node string) bool {
	if s.store == nil || s.selected != "" {
		return true
	}
	now := time.Now()
	if (s.exitWatch == nil || !s.exitWatch.Active()) && !s.domainAvoid.Active(now) {
		return true
	}
	host := targetHost(metadata)
	if s.domainAvoid.Admit(s.exitWatch, host, node, now, smart.ProbeTimeout, false, true) {
		return true
	}
	// The restrictions may have changed after ranking. Only the current
	// fallback candidate can reserve access through an active block.
	for _, p := range s.responseCandidates(metadata, s.GetProxies(false), false) {
		if p.Name() == node {
			return s.domainAvoid.Admit(s.exitWatch, host, node, time.Now(), smart.ProbeTimeout, true, true)
		}
	}
	return false
}
