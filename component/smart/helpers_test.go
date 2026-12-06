package smart

import "time"

// Test-only helpers for state that production code no longer reads or writes
// through these entry points.

func (s *Store) FlushByGroup(group, config string) error {
	return s.FlushByLevel("group", config, group)
}

func (a *DomainAvoidance) Suppressed(host, proxy string, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.blockFor(host, proxy, now).host != ""
}

func (rt *RouteTable) IsTCPProbed(key, domain string) bool {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row, ok := rt.rows[key]
	if !ok {
		return false
	}
	cell := row.domain(domain)
	return cell != nil && cell.tcpProbed
}

// SetBestProxy sets the best proxy for a route key's domain.
func (rt *RouteTable) SetBestProxy(key, domain, proxy string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.setDomainState(key, domain, proxy, true, false, true)
}
func (rt *RouteTable) PromoteTCPBestIfCurrent(key, domain, incumbent, challenger string) bool {
	return rt.promoteTCPBestIfCurrent(key, domain, incumbent, challenger, false)
}

func (rt *RouteTable) SetBestProxyAndTCPProbedPreserveEvaluation(key, domain, proxy string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.setDomainState(key, domain, proxy, true, true, false)
}

func (rt *RouteTable) RouteFamilyTTFBProxyCount(domain string) int {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	family := RouteFamily(domain)
	seen := make(map[string]struct{})
	if row := rt.rows[family]; row != nil {
		for _, dc := range row.nearby(domain) {
			for proxy, cell := range dc.proxies {
				if cell.HasTTFBSample {
					seen[proxy] = struct{}{}
				}
			}
		}
	}
	return len(seen)
}

// TouchRow updates the last-used timestamp for LRU tracking.
func (rt *RouteTable) TouchRow(key string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row, ok := rt.rows[key]
	if !ok {
		return
	}
	row.lastUsed = time.Now().Unix()
	rt.touchLRU(key)
}
