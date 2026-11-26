package smart

import (
	"net/netip"
	"strings"
	"sync"
	"time"
)

type domainAnswer struct {
	at        time.Time
	reachable bool
}

type domainBlockKey struct {
	host, proxy string
}

type domainBlock struct {
	until, trialUntil time.Time
	trialHost         string
}

// DomainAvoidance tracks recent HTTP probe evidence independently of the
// routing tree. Evidence always uses the full hostname.
type DomainAvoidance struct {
	mu        sync.Mutex
	families  map[string]map[string]map[string]domainAnswer
	blocks    map[domainBlockKey]domainBlock
	nextPrune time.Time
}

func (a *DomainAvoidance) Observe(host, proxy string, success bool, now time.Time) {
	if _, err := netip.ParseAddr(host); host == "" || err == nil {
		return
	}
	root := RouteFamily(host)
	a.mu.Lock()
	defer a.mu.Unlock()
	if !now.Before(a.nextPrune) {
		a.prune(now)
		a.nextPrune = now.Add(suspectConfirmWindow)
	}
	if a.families == nil {
		a.families = make(map[string]map[string]map[string]domainAnswer)
		a.blocks = make(map[domainBlockKey]domainBlock)
	}
	hosts := a.families[root]
	if hosts == nil {
		hosts = make(map[string]map[string]domainAnswer)
		a.families[root] = hosts
	}
	answers := hosts[host]
	if answers == nil {
		answers = make(map[string]domainAnswer)
		hosts[host] = answers
	}
	answers[proxy] = domainAnswer{now, success}

	// The new answer supplies one half of a same-host comparison. The same
	// control proxy must also reach a second host that the failing proxy cannot.
	for peer, answer := range answers {
		if peer == proxy || answer.reachable == success || !recentAnswer(answer, now) {
			continue
		}
		failed, control := proxy, peer
		if success {
			failed, control = peer, proxy
		}
		for other, evidence := range hosts {
			if other == host {
				continue
			}
			refusal, reachable := evidence[failed], evidence[control]
			if refusal.reachable || !reachable.reachable || !recentAnswer(refusal, now) || !recentAnswer(reachable, now) {
				continue
			}
			scope := host
			for other != scope && !strings.HasSuffix(other, "."+scope) {
				_, scope, _ = strings.Cut(scope, ".")
			}
			key := domainBlockKey{scope, failed}
			if block := a.blocks[key]; !now.Before(block.until) {
				a.blocks[key] = domainBlock{until: now.Add(probeRegionalBlockTTL)}
			}
		}
	}
}

func recentAnswer(answer domainAnswer, now time.Time) bool {
	return !answer.at.IsZero() && now.Sub(answer.at) < suspectConfirmWindow
}

func (a *DomainAvoidance) prune(now time.Time) {
	for root, hosts := range a.families {
		for host, answers := range hosts {
			for proxy, answer := range answers {
				if now.Sub(answer.at) >= probeRegionalBlockTTL {
					delete(answers, proxy)
				}
			}
			if len(answers) == 0 {
				delete(hosts, host)
			}
		}
		if len(hosts) == 0 {
			delete(a.families, root)
		}
	}
	for key, block := range a.blocks {
		if !now.Before(block.until) {
			delete(a.blocks, key)
		}
	}
}

func (a *DomainAvoidance) Active() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.blocks) != 0
}

// Suppressed matches ancestor blocks unless the exact host has since answered.
func (a *DomainAvoidance) Suppressed(host, proxy string, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.blockFor(host, proxy, now).host != ""
}

func (a *DomainAvoidance) blockFor(host, proxy string, now time.Time) domainBlockKey {
	if len(a.blocks) == 0 {
		return domainBlockKey{}
	}
	root := RouteFamily(host)
	answer := a.families[root][host][proxy]
	if answer.reachable && now.Sub(answer.at) < probeRegionalBlockTTL {
		return domainBlockKey{}
	}
	// Prefer the broadest active block so adjacent subdomains share its trial lease.
	var match domainBlockKey
	for ancestor := host; ancestor != ""; {
		key := domainBlockKey{ancestor, proxy}
		if now.Before(a.blocks[key].until) {
			match = key
		}
		if ancestor == root {
			break
		}
		_, ancestor, _ = strings.Cut(ancestor, ".")
	}
	return match
}

// AllowTrial leases one target hostname per block, including repeated checks for that hostname.
func (a *DomainAvoidance) AllowTrial(host, proxy string, now time.Time, lease time.Duration) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := a.blockFor(host, proxy, now)
	if key.host == "" {
		return true
	}
	block := a.blocks[key]
	if now.Before(block.trialUntil) {
		return block.trialHost == host
	}
	block.trialHost = host
	block.trialUntil = now.Add(lease)
	a.blocks[key] = block
	return true
}
