package smart

import (
	"fmt"
	"math"
	"math/rand"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/orderedmap"
	"github.com/metacubex/mihomo/log"
	"golang.org/x/net/publicsuffix"
)

const DefaultMaxRows = 798

const RouteTableMetaKey = "__domain_tree__"

// MaxTTFBProxiesPerRank caps how many TTFB-group proxies RankByScore keeps.
// Even when many proxies have a TTFB sample, only the top-N by score survive;
// the rest of the candidate list is filled by the latency (non-TTFB) group.
const MaxTTFBProxiesPerRank = 6

// MaxProxyCellsPerDomain bounds detailed, domain-specific observations.
// Ranking is score-based, but storage eviction is recency-based so an early
// high score cannot occupy a slot forever and starve new proxies of samples.
const MaxProxyCellsPerDomain = 12

// MaxExploreRoutes bounds exploration cadence counters whose routes may
// otherwise outlive the bounded row/domain tables indefinitely.
const MaxExploreRoutes = 1024

const maxFailedCount = 10.0

// ProxyAttributes holds tracked connection quality metrics.
type ProxyAttributes struct {
	PkgLoss     float64 `json:"pkg_loss"`
	Latency     int64   `json:"latency"`
	TTFB        int64   `json:"ttfb"`
	Speed       float64 `json:"speed"`
	Score       float64 `json:"score"`
	FailedCount float64 `json:"failed_count"`
	Jitter      float64 `json:"jitter"`
}

// TTFBPrior summarizes end-to-end TTFB observations for one proxy. Mean and
// StdDev are in milliseconds. Samples counts independent route/domain cells,
// not raw requests, because each cell already stores an EMA.
type TTFBPrior struct {
	Mean    float64
	StdDev  float64
	Samples int
}

// ExplorationRisk is the observed request-level cost of trying a challenger.
// Positive regret means the served request was slower than the incumbent's
// historical TTFB; negative regret means exploration improved it.
type ExplorationRisk struct {
	Mean    float64
	StdDev  float64
	Samples int64
}

// ProxyRecord is the per-proxy entry in a route table row.
type ProxyRecord struct {
	Name       string          `json:"name"`
	UseCount   int64           `json:"use_count"`
	Attributes ProxyAttributes `json:"attributes"`
}

// Each row is the root of a domain or IP subtree within one Smart group.
type rowEntry struct {
	key      string
	lastUsed int64
	root     domainNode
	rowDirty bool
}

type domainNode struct {
	cell     *domainCell
	children *orderedmap.OrderedMap[string, *domainNode]
}

// DomainBucket retains the registrable domain and at most two subdomain labels.
func DomainBucket(host string) string {
	root := RouteFamily(host)
	if host == root {
		return host
	}
	labels := strings.Split(strings.TrimSuffix(host, "."+root), ".")
	if len(labels) > 2 {
		return strings.Join(labels[len(labels)-2:], ".") + "." + root
	}
	return host
}

func (r *rowEntry) node(domain string, create bool) *domainNode {
	node := &r.root
	if domain == r.key {
		return node
	}
	suffix := "." + r.key
	prefix := strings.TrimSuffix(domain, suffix)
	labels := strings.Split(prefix, ".")
	if prefix == domain {
		labels = []string{domain}
	}
	for i := len(labels) - 1; i >= 0; i-- {
		label := labels[i]
		var next *domainNode
		if node.children != nil {
			next = node.children.Value(label)
		}
		if next == nil {
			if !create {
				return nil
			}
			if node.children == nil {
				node.children = orderedmap.New[string, *domainNode]()
			}
			next = &domainNode{}
			node.children.Set(label, next)
		}
		node = next
	}
	return node
}

func (r *rowEntry) domain(domain string) *domainCell {
	if node := r.node(domain, false); node != nil {
		return node.cell
	}
	return nil
}

func (n *domainNode) visit(visit func(*domainCell) bool) bool {
	if n.cell != nil && !visit(n.cell) {
		return false
	}
	if n.children != nil {
		for child := n.children.Newest(); child != nil; child = child.Prev() {
			if !child.Value.visit(visit) {
				return false
			}
		}
	}
	return true
}

func (r *rowEntry) domains() []*domainCell {
	var cells []*domainCell
	r.root.visit(func(cell *domainCell) bool {
		cells = append(cells, cell)
		return true
	})
	return cells
}

const maxPriorNeighbors = 64

// nearby visits the closest branch before the rest of the root and bounds work
// even when a domain has many subdomains.
func (r *rowEntry) nearby(domain string) []*domainCell {
	var cells []*domainCell
	seen := make(map[*domainCell]struct{})
	add := func(cell *domainCell) bool {
		if cell != nil {
			if _, exists := seen[cell]; !exists {
				seen[cell] = struct{}{}
				cells = append(cells, cell)
			}
		}
		return len(cells) < maxPriorNeighbors
	}
	add(r.domain(domain))
	parent := &r.root
	if prefix := strings.TrimSuffix(domain, "."+r.key); prefix != domain {
		parent = r.node(prefix[strings.LastIndexByte(prefix, '.')+1:]+"."+r.key, false)
		if parent != nil {
			add(parent.cell)
		}
	}
	add(r.root.cell)
	if parent != nil && parent != &r.root && !parent.visit(add) {
		return cells
	}
	if r.root.children != nil {
		for child := r.root.children.Newest(); child != nil; child = child.Prev() {
			if child.Value != parent && !child.Value.visit(add) {
				break
			}
		}
	}
	return cells
}

// domainCell holds one hostname or IP bucket's routing decisions and quality.
type domainCell struct {
	domainName             string
	tcpBestProxy           string
	bestGeneration         uint64
	doubtLeaseUntil        time.Time
	doubtTrial             uint64
	doubtNextTrial         time.Time
	downloadPreferredUntil time.Time
	udpBestProxy           string
	tcpProbed              bool
	lastUsed               int64 // last observed activity
	firstUsed              int64 // first observation in this process
	tcpEvaluatedAt         int64 // last time TCP best was evaluated, not merely reused
	udpEvaluatedAt         int64 // last time UDP best was evaluated, not merely reused
	proxies                map[string]*proxyCell
	// Observation LRU; current TCP and UDP bests are protected on eviction.
	proxyOrder []string
}

// ShouldExplore advances this route's request counter and returns true once
// every N known-route requests. Sibling observations inform risk pruning, but
// must not consume this route's opportunities to gather its own TTFB samples.
func (rt *RouteTable) ShouldExplore(key, domain string, every uint64) bool {
	if every == 0 {
		return false
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	route := domain
	if key != "" {
		route = key + "\x00" + domain
	}
	if _, exists := rt.exploreCounts[route]; !exists && len(rt.exploreCounts) >= MaxExploreRoutes {
		evict := rt.exploreOrder[0]
		rt.exploreOrder = rt.exploreOrder[1:]
		delete(rt.exploreCounts, evict)
	}
	if _, exists := rt.exploreCounts[route]; exists {
		rt.exploreOrder = moveToBack(rt.exploreOrder, route)
	} else {
		rt.exploreOrder = append(rt.exploreOrder, route)
	}
	rt.exploreCounts[route]++
	return rt.exploreCounts[route]%every == 0
}

type proxyCell struct {
	ttfbDoubt             *qualityDoubt
	downloadDoubt         *qualityDoubt
	ttfbObservedAt        time.Time // runtime freshness; not restored from persisted observations
	Name                  string
	UseCount              int64
	FailedCount           float64
	Latency               int64   // EMA, 0 means no sample yet
	TTFB                  int64   // EMA of time-to-first-byte (ms), 0 means no sample yet
	PkgLoss               float64 // EMA
	Speed                 float64 // EMA
	Jitter                float64 // EMA of |sample - previous TTFB EMA|, 0 means no sample yet
	Score                 float64 // non-EMA score derived from latency, speed, pkgLoss and failedCount
	HasLatencySample      bool
	HasTTFBSample         bool
	HasPkgLossSample      bool
	HasSpeedSample        bool
	HasJitterSample       bool
	ExplorationRegretMean float64
	ExplorationRegretM2   float64
	ExplorationSamples    int64
	Dirty                 bool // true when cell has unsaved changes
}

func (c *proxyCell) hasSample() bool {
	return c.HasLatencySample || c.HasTTFBSample || c.HasPkgLossSample || c.HasSpeedSample || c.HasJitterSample
}

// hasData is true when the cell has any sample or a failure count, so a proxy
// that has only failed is still scored with the failure penalty rather than a
// neutral health-check score.
func (c *proxyCell) hasData() bool {
	return c.hasSample() || c.FailedCount > 0
}

// DomainSnapshot is a read-only copy of one domain's routing state for the REST API.
type DomainSnapshot struct {
	Name         string                 `json:"name"`
	BestProxy    string                 `json:"best_proxy"` // TCP best; retained for API compatibility
	UDPBestProxy string                 `json:"udp_best_proxy"`
	TCPProbed    bool                   `json:"tcp_probed"`
	LastUsed     int64                  `json:"last_used"`
	Proxies      map[string]ProxyRecord `json:"proxies"`
}

// RowSnapshot is a read-only copy of a row for the REST API.
type RowSnapshot struct {
	Key       string           `json:"key"`
	BestProxy string           `json:"best_proxy"`
	TCPProbed bool             `json:"tcp_probed"`
	LastUsed  int64            `json:"last_used"`
	Domains   []DomainSnapshot `json:"domains"`
}

// TableSnapshot is a read-only copy of the full route table.
type TableSnapshot struct {
	Group    string        `json:"group"`
	RowCount int           `json:"row_count"`
	Rows     []RowSnapshot `json:"rows"`
}

// RouteTable is a concurrent-safe in-memory routing table.
// Each row is keyed by "ASN:<number> <org>" (e.g. "ASN:13335 Cloudflare")
// or "TARGET:<name>".
// Rows are LRU-evicted when the table exceeds maxRows.
type RouteTable struct {
	mu      sync.RWMutex
	rows    map[string]*rowEntry
	maxRows int
	// LRU order: index 0 = least recently used
	lruOrder []string
	// proxyAttrs holds the per-proxy aggregation computed by AggregateByProxy.
	// It backs discovery ordering (exploreOrder) and the REST aggregation
	// snapshot.  It is NOT part of calculateScore, which uses only the
	// per-target (cell) view.  A missing proxy means "no aggregation yet".
	proxyAttrs         map[string]ProxyAttributes
	exploreCounts      map[string]uint64
	exploreOrder       []string
	tableDirty         bool
	nextBestGeneration uint64
}

// NewRouteTable creates a new RouteTable with the given capacity.
func NewRouteTable(maxRows int) *RouteTable {
	if maxRows <= 0 {
		maxRows = DefaultMaxRows
	}
	return &RouteTable{
		rows:          make(map[string]*rowEntry),
		maxRows:       maxRows,
		lruOrder:      make([]string, 0, maxRows),
		proxyAttrs:    make(map[string]ProxyAttributes),
		exploreCounts: make(map[string]uint64),
		exploreOrder:  make([]string, 0, MaxExploreRoutes),
	}
}

// getOrCreateRow returns the row for key, creating it if needed and handling LRU eviction.
// Must be called with mu held (write lock for creation, read lock for lookup-only).
func (rt *RouteTable) getOrCreateRow(key string) *rowEntry {
	row, ok := rt.rows[key]
	if ok {
		return row
	}

	if len(rt.rows) >= rt.maxRows {
		delete(rt.rows, rt.lruOrder[0])
		rt.lruOrder = rt.lruOrder[1:]
	}

	row = &rowEntry{key: key, lastUsed: time.Now().Unix()}
	rt.rows[key] = row
	rt.lruOrder = append(rt.lruOrder, key)
	rt.tableDirty = true
	log.Debugln("[Smart] LRU create key=%s size=%d capacity=%d", key, len(rt.rows), rt.maxRows)
	return row
}

// moveToBack moves key to the end of list, returning the new slice.
func moveToBack(list []string, key string) []string {
	if len(list) == 0 || list[len(list)-1] == key {
		return list
	}
	for i, k := range list {
		if k == key {
			return append(append(list[:i], list[i+1:]...), key)
		}
	}
	return list
}

// touchLRU moves key to the most-recently-used end of the LRU list.
// Must be called with mu held.
func (rt *RouteTable) touchLRU(key string) {
	if len(rt.lruOrder) > 0 && rt.lruOrder[len(rt.lruOrder)-1] != key {
		rt.lruOrder = moveToBack(rt.lruOrder, key)
		rt.tableDirty = true
	}
}

// getOrCreateDomainCell creates only the path to an observed domain.
func (rt *RouteTable) getOrCreateDomainCell(row *rowEntry, domain string) *domainCell {
	node := row.node(domain, true)
	if node.cell == nil {
		now := time.Now().Unix()
		node.cell = &domainCell{
			domainName: domain,
			firstUsed:  now,
			lastUsed:   now,
			proxies:    make(map[string]*proxyCell),
			proxyOrder: make([]string, 0, MaxProxyCellsPerDomain),
		}
		row.rowDirty = true
	}
	return node.cell
}

// GetBestProxy returns the current best proxy for a route key's domain.
func (rt *RouteTable) GetBestProxy(key, domain string) (string, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row, ok := rt.rows[key]
	if !ok {
		return "", false
	}
	cell := row.domain(domain)
	if cell == nil || cell.tcpBestProxy == "" {
		return "", false
	}
	return cell.tcpBestProxy, true
}

// GetBestProxyIfFresh returns the current best proxy for a route key's domain
// when that domain's best is younger than maxAge.
func (rt *RouteTable) GetBestProxyIfFresh(key, domain string, maxAge time.Duration) (string, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row, ok := rt.rows[key]
	if !ok {
		return "", false
	}
	cell := row.domain(domain)
	if cell == nil || cell.tcpBestProxy == "" {
		return "", false
	}
	if time.Since(time.Unix(cell.tcpEvaluatedAt, 0)) >= maxAge {
		return "", false
	}
	return cell.tcpBestProxy, true
}

// GetUDPBestProxyIfFresh returns the current UDP best for a route key's domain
// when it was used within maxAge.
func (rt *RouteTable) GetUDPBestProxyIfFresh(key, domain string, maxAge time.Duration) (string, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row, ok := rt.rows[key]
	if !ok {
		return "", false
	}
	cell := row.domain(domain)
	if cell == nil || cell.udpBestProxy == "" {
		return "", false
	}
	if time.Since(time.Unix(cell.udpEvaluatedAt, 0)) >= maxAge {
		return "", false
	}
	return cell.udpBestProxy, true
}

// IsTCPProbed returns whether the route key's domain has completed TCP discovery.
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

// setDomainState updates a domain's routing state.  Caller holds mu.
func (rt *RouteTable) setDomainState(key, domain, proxy string, setBest, tcpProbed, evaluated bool) {
	row := rt.getOrCreateRow(key)
	cell := rt.getOrCreateDomainCell(row, domain)
	if setBest {
		if cell.tcpBestProxy != proxy {
			rt.nextBestGeneration++
			cell.bestGeneration = rt.nextBestGeneration
			cell.downloadPreferredUntil = time.Time{}
			cell.doubtLeaseUntil = time.Time{}
		}
		cell.tcpBestProxy = proxy
	}
	cell.tcpProbed = tcpProbed
	cell.lastUsed = time.Now().Unix()
	if evaluated {
		cell.tcpEvaluatedAt = cell.lastUsed
	}
	row.lastUsed = time.Now().Unix()
	row.rowDirty = true

	rt.touchLRU(key)
}

// SetBestProxy sets the best proxy for a route key's domain.
func (rt *RouteTable) SetBestProxy(key, domain, proxy string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.setDomainState(key, domain, proxy, true, false, true)
}

// SetUDPBestProxy updates UDP routing state without modifying TCP best/probed.
func (rt *RouteTable) SetUDPBestProxy(key, domain, proxy string, evaluated bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.getOrCreateRow(key)
	cell := rt.getOrCreateDomainCell(row, domain)
	cell.udpBestProxy = proxy
	cell.lastUsed = time.Now().Unix()
	if evaluated {
		cell.udpEvaluatedAt = cell.lastUsed
	}
	row.lastUsed = cell.lastUsed
	row.rowDirty = true

	rt.touchLRU(key)
}

// SetTCPProbed marks a route key's domain as having completed TCP discovery.
func (rt *RouteTable) SetTCPProbed(key, domain string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.setDomainState(key, domain, "", false, true, true)
}

// SetTCPProbedPreserveEvaluation records a successful exploration dial without
// replacing the best or refreshing its evaluation time. Another in-flight
// request may already have promoted a new best since this dial began.
func (rt *RouteTable) SetTCPProbedPreserveEvaluation(key, domain string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.setDomainState(key, domain, "", false, true, false)
}

// PromoteTCPBestIfCurrent prevents a late dial or exploration result from
// replacing a best that changed after the request captured its incumbent.
func (rt *RouteTable) PromoteTCPBestIfCurrent(key, domain, incumbent, challenger string) bool {
	return rt.promoteTCPBestIfCurrent(key, domain, incumbent, challenger, false)
}

// PromoteTCPBestAfterFallback also accepts an empty best: a failed dial may
// have cleared the incumbent before the fallback connected.
func (rt *RouteTable) PromoteTCPBestAfterFallback(key, domain, incumbent, fallback string) bool {
	return rt.promoteTCPBestIfCurrent(key, domain, incumbent, fallback, true)
}

func (rt *RouteTable) promoteTCPBestIfCurrent(key, domain, incumbent, challenger string, allowEmpty bool) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row, ok := rt.rows[key]
	if !ok {
		return false
	}
	cell := row.domain(domain)
	if cell == nil || cell.tcpBestProxy != incumbent && (!allowEmpty || cell.tcpBestProxy != "") {
		return false
	}
	rt.setDomainState(key, domain, challenger, true, true, true)
	return true
}

// SetBestProxyAndTCPProbed sets the domain's best proxy and TCP-probed flag
// atomically, so a MarkFailed interleaving cannot leave bestProxy empty with
// tcpProbed set.
func (rt *RouteTable) SetBestProxyAndTCPProbed(key, domain, proxy string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.setDomainState(key, domain, proxy, true, true, true)
}

// SetBestProxyAndTCPProbedPreserveEvaluation records a successful reuse of the
// current TCP best without extending its evaluation freshness window.
func (rt *RouteTable) SetBestProxyAndTCPProbedPreserveEvaluation(key, domain, proxy string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.setDomainState(key, domain, proxy, true, true, false)
}

// getOrCreateCell returns the proxy cell within a domain, creating it if needed.
// Must be called with mu held.
func (rt *RouteTable) getOrCreateCell(dc *domainCell, proxy string) *proxyCell {
	cell, ok := dc.proxies[proxy]
	if ok {
		dc.proxyOrder = moveToBack(dc.proxyOrder, proxy)
		return cell
	}

	if len(dc.proxies) >= MaxProxyCellsPerDomain {
		evictIdx := -1
		// Prefer a clean LRU cell. Best proxies are routing state rather than
		// disposable observations and must remain resident.
		for i, name := range dc.proxyOrder {
			if name == dc.tcpBestProxy || name == dc.udpBestProxy {
				continue
			}
			if existing := dc.proxies[name]; existing != nil && !existing.Dirty {
				evictIdx = i
				break
			}
		}
		// Preserve the hard bound even when every cell changed since the last
		// persistence pass; the oldest non-best observation is least valuable.
		if evictIdx < 0 {
			for i, name := range dc.proxyOrder {
				if name != dc.tcpBestProxy && name != dc.udpBestProxy {
					evictIdx = i
					break
				}
			}
		}
		if evictIdx >= 0 {
			evict := dc.proxyOrder[evictIdx]
			dc.proxyOrder = append(dc.proxyOrder[:evictIdx], dc.proxyOrder[evictIdx+1:]...)
			delete(dc.proxies, evict)
		}
	}

	cell = &proxyCell{Name: proxy}
	dc.proxies[proxy] = cell
	dc.proxyOrder = append(dc.proxyOrder, proxy)
	return cell
}

// applyEMA weights the old value and the new sample 4:1.
func applyEMA(old, new float64, hasSample bool) float64 {
	if !hasSample {
		return new
	}
	return old*4.0/5.0 + new/5.0
}

// Challenger feedback adapts faster without discarding prior observations.
func applyObservationEMA(old, sample float64, hasSample, exploration bool) float64 {
	if exploration && hasSample {
		return old*2.0/3.0 + sample/3.0
	}
	return applyEMA(old, sample, hasSample)
}

func applyEMAInt64(old, new int64, hasSample bool) int64 {
	return int64(applyEMA(float64(old), float64(new), hasSample))
}

// calculateScore computes a proxy score whose response-time term is responseTime.
// Pass latency for the legacy latency-derived score, or TTFB to score by
// time-to-first-byte instead.  All other dimensions (speed, pkgLoss,
// failedCount, jitter) apply identically.
func calculateScore(responseTime int64, speed float64, pkgLoss float64, failedCount float64, jitter float64) float64 {
	score := 0.0
	// Response Time
	if responseTime > 0 {
		score = 100.0 / (math.Max(float64(responseTime), 50.0) +
			math.Max(jitter, 10.0))
	}
	// Speed
	if speed > 0 {
		// x is speed in MiB/s. Expm1 evaluates 1-exp(-0.5*x) accurately
		// even for small positive speeds; twice this value saturates at 2.
		score += -2.0 * math.Expm1(-0.5*speed/1024.0/1024.0)
	}
	// Packet Loss
	score = score * (1 - math.Pow(pkgLoss, 0.7))
	// Failed Panalty
	if failedCount > 0 {
		score *= math.Pow(0.8, failedCount)
	}
	return score
}

// RefreshScores updates non-EMA scores for existing proxy samples in a route
// key's domain.
func (rt *RouteTable) RefreshScores(key, domain string, proxies []string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row, ok := rt.rows[key]
	if !ok {
		return
	}
	dc := row.domain(domain)
	if dc == nil {
		return
	}
	for _, proxy := range proxies {
		cell, ok := dc.proxies[proxy]
		if !ok || !cell.hasData() {
			continue
		}
		cell.Score = calculateScore(cell.Latency, cell.Speed, cell.PkgLoss, cell.FailedCount, cell.Jitter)
	}
}

// UpdateLatency updates the EMA latency for a (key, domain, proxy) triple.
func (rt *RouteTable) UpdateLatency(key, domain, proxy string, latency int64) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.getOrCreateRow(key)
	dc := rt.getOrCreateDomainCell(row, domain)
	cell := rt.getOrCreateCell(dc, proxy)
	cell.Latency = applyEMAInt64(cell.Latency, latency, cell.HasLatencySample)
	cell.HasLatencySample = true

	cell.Dirty = true

	row.lastUsed = time.Now().Unix()
	rt.touchLRU(key)
}

// ProxyHasTTFBSample reports whether a proxy has an end-to-end first-byte
// sample for this route key and domain.
func (rt *RouteTable) ProxyHasTTFBSample(key, domain, proxy string) bool {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row, ok := rt.rows[key]
	if !ok {
		return false
	}
	dc := row.domain(domain)
	if dc == nil {
		return false
	}
	cell, ok := dc.proxies[proxy]
	return ok && cell.HasTTFBSample
}

// RouteFamily returns the registrable-domain root of the domain suffix tree.
// A leading fake-IP wildcard describes a deeper hostname and does not change
// that root. Public suffixes alone never form a family.
func RouteFamily(domain string) string {
	host := strings.TrimPrefix(strings.ToLower(strings.TrimSuffix(domain, ".")), "*.")
	if _, err := netip.ParseAddr(host); err == nil {
		return host
	}
	if root, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
		return root
	}
	parts := strings.Split(host, ".")
	if len(parts) >= 2 {
		return strings.Join(parts[len(parts)-2:], ".")
	}
	return host
}

// DomainTreeSimilarity measures proximity in a reversed, public-suffix-aware
// domain tree. Siblings under one registrable domain are related; an ancestor
// and descendant sharing a longer private suffix are closer. A public suffix
// by itself contributes no similarity.
func DomainTreeSimilarity(a, b string) float64 {
	labels := func(domain string) (string, []string) {
		host := strings.TrimPrefix(strings.ToLower(strings.TrimSuffix(domain, ".")), "*.")
		root := RouteFamily(host)
		if root == "" || !strings.HasSuffix(host, root) {
			return root, nil
		}
		rootLabels := strings.Split(root, ".")
		public, _ := publicsuffix.PublicSuffix(root)
		publicLabels := 0
		if public != "" {
			publicLabels = len(strings.Split(public, "."))
		}
		privateCount := len(rootLabels) - publicLabels
		if privateCount < 1 {
			privateCount = 1
		}
		privateRoot := rootLabels[:privateCount]
		sub := strings.TrimSuffix(host, "."+root)
		parts := append([]string{}, privateRoot...)
		if sub != host && sub != "" {
			subLabels := strings.Split(sub, ".")
			for i := len(subLabels) - 1; i >= 0; i-- {
				parts = append(parts, subLabels[i])
			}
		}
		return root, parts
	}
	rootA, aParts := labels(a)
	rootB, bParts := labels(b)
	if rootA == "" || rootA != rootB {
		return 0
	}
	shared := 0
	for shared < len(aParts) && shared < len(bParts) && aParts[shared] == bParts[shared] {
		shared++
	}
	if shared == 0 {
		return 0
	}
	distance := len(aParts) + len(bParts) - 2*shared
	return 1 / float64(1+distance)
}

func performanceSignatureSimilarity(a, b *domainCell) float64 {
	x, y := make([]float64, 0), make([]float64, 0)
	for proxy, ac := range a.proxies {
		bc, ok := b.proxies[proxy]
		if !ok || !ac.HasTTFBSample || !bc.HasTTFBSample {
			continue
		}
		x, y = append(x, float64(ac.TTFB)), append(y, float64(bc.TTFB))
	}
	if len(x) < 3 {
		return 1
	}
	mx, my := 0.0, 0.0
	for i := range x {
		mx, my = mx+x[i], my+y[i]
	}
	mx, my = mx/float64(len(x)), my/float64(len(y))
	cov, vx, vy := 0.0, 0.0, 0.0
	for i := range x {
		dx, dy := x[i]-mx, y[i]-my
		cov, vx, vy = cov+dx*dy, vx+dx*dx, vy+dy*dy
	}
	if vx == 0 || vy == 0 {
		return 1
	}
	correlation := cov / math.Sqrt(vx*vy)
	return math.Max(0, math.Min(1, (correlation+1)/2))
}

func summarizeValues(values []float64, floorFraction float64) (TTFBPrior, bool) {
	if len(values) == 0 {
		return TTFBPrior{}, false
	}
	mean := 0.0
	for _, value := range values {
		mean += value
	}
	mean /= float64(len(values))
	variance := 0.0
	for _, value := range values {
		delta := value - mean
		variance += delta * delta
	}
	variance /= float64(len(values))
	stddev := math.Sqrt(variance)
	if floor := mean * floorFraction; stddev < floor {
		stddev = floor
	}
	return TTFBPrior{Mean: mean, StdDev: stddev, Samples: len(values)}, true
}

// similarDomainWeight preserves the same-site structural prior and uses
// common proxy observations only as a mild posterior correction.
func similarDomainWeight(domain, name string, current, other *domainCell) float64 {
	if name == domain {
		return 0
	}
	similarity := DomainTreeSimilarity(domain, name)
	if similarity == 0 {
		return 0
	}
	weight := .75 + .25*similarity
	if current != nil {
		weight *= .75 + .25*performanceSignatureSimilarity(current, other)
	}
	return weight
}

// SimilarFailedCount averages failure penalties from up to eight nearest
// nearby buckets under the same root. Observed zero-penalty cells
// participate; failure-only cells need no TTFB sample. Empty placeholders and
// the current bucket never contributes. Source cells
// retain their normal success reset and time decay; no shared state is stored.
func (rt *RouteTable) SimilarFailedCount(key, domain, proxy string) float64 {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row := rt.rows[key]
	if row == nil {
		return 0
	}
	type neighbor struct {
		value, weight float64
		domain        string
	}
	neighbors := make([]neighbor, 0)
	current := row.domain(domain)
	for _, dc := range row.nearby(domain) {
		cell := dc.proxies[proxy]
		if cell == nil || !(cell.hasData() || cell.UseCount > 0) {
			continue
		}
		if weight := similarDomainWeight(domain, dc.domainName, current, dc); weight > 0 {
			neighbors = append(neighbors, neighbor{cell.FailedCount, weight, dc.domainName})
		}
	}
	// Deterministic ties prevent map iteration from changing the selected eight.
	sort.Slice(neighbors, func(i, j int) bool {
		if neighbors[i].weight != neighbors[j].weight {
			return neighbors[i].weight > neighbors[j].weight
		}
		return neighbors[i].domain < neighbors[j].domain
	})
	if len(neighbors) > 8 {
		neighbors = neighbors[:8]
	}
	total, sum := 0.0, 0.0
	for _, n := range neighbors {
		total += n.weight
		sum += n.weight * n.value
	}
	if total == 0 {
		return 0
	}
	return sum / total
}

// SimilarTTFBPrior combines the nearest domains under the same registrable
// root. Domain-tree proximity is the prior weight; once both domains have at
// least three common proxy observations, their performance-signature
// correlation becomes a posterior correction.
func (rt *RouteTable) SimilarTTFBPrior(key, domain, proxy string) (TTFBPrior, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	return rt.similarTTFBPriorLocked(key, domain, proxy, time.Time{})
}

// FreshSimilarTTFBPrior excludes expired observations. Restored cells have no runtime observation timestamp.
func (rt *RouteTable) FreshSimilarTTFBPrior(key, domain, proxy string, cutoff time.Time) (TTFBPrior, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	return rt.similarTTFBPriorLocked(key, domain, proxy, cutoff)
}

// FreshCurrentTTFBPrior requires this route's own recent observation.
func (rt *RouteTable) FreshCurrentTTFBPrior(key, domain, proxy string, cutoff time.Time) (TTFBPrior, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	if row := rt.rows[key]; row != nil {
		if dc := row.domain(domain); dc != nil {
			if cell := dc.proxies[proxy]; cell != nil && cell.HasTTFBSample && !cell.ttfbObservedAt.Before(cutoff) {
				jitter := cell.Jitter
				if !cell.HasJitterSample {
					jitter = float64(cell.TTFB) * .15
				}
				return TTFBPrior{Mean: float64(cell.TTFB), StdDev: jitter, Samples: 1}, true
			}
		}
	}
	return TTFBPrior{}, false
}

func (rt *RouteTable) similarTTFBPriorLocked(key, domain, proxy string, cutoff time.Time) (TTFBPrior, bool) {
	row := rt.rows[key]
	if row == nil {
		return TTFBPrior{}, false
	}
	type neighbor struct {
		value, weight float64
		domain        string
	}
	neighbors := make([]neighbor, 0)
	current := row.domain(domain)
	for _, dc := range row.nearby(domain) {
		cell := dc.proxies[proxy]
		if cell == nil || !cell.HasTTFBSample || (!cutoff.IsZero() && cell.ttfbObservedAt.Before(cutoff)) {
			continue
		}
		if weight := similarDomainWeight(domain, dc.domainName, current, dc); weight > 0 {
			neighbors = append(neighbors, neighbor{float64(cell.TTFB), weight, dc.domainName})
		}
	}
	if len(neighbors) == 0 {
		return TTFBPrior{}, false
	}
	sort.Slice(neighbors, func(i, j int) bool {
		if neighbors[i].weight == neighbors[j].weight {
			return neighbors[i].domain < neighbors[j].domain
		}
		return neighbors[i].weight > neighbors[j].weight
	})
	if len(neighbors) > 8 {
		neighbors = neighbors[:8]
	}
	total, mean := 0.0, 0.0
	for _, n := range neighbors {
		total, mean = total+n.weight, mean+n.value*n.weight
	}
	mean /= total
	variance := 0.0
	for _, n := range neighbors {
		variance += n.weight * (n.value - mean) * (n.value - mean)
	}
	variance /= total
	stddev := math.Sqrt(variance)
	avgWeight := total / float64(len(neighbors))
	if floor := mean * (.20 + .20*(1-avgWeight)); stddev < floor {
		stddev = floor
	}
	return TTFBPrior{Mean: mean, StdDev: stddev, Samples: len(neighbors)}, true
}

// RouteTTFBProxyCount returns how many proxies have a TTFB observation on
// this exact route. Sibling observations must not count as local coverage.
func (rt *RouteTable) RouteTTFBProxyCount(key, domain string) int {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row, ok := rt.rows[key]
	if !ok {
		return 0
	}
	dc := row.domain(domain)
	if dc == nil {
		return 0
	}
	count := 0
	for _, cell := range dc.proxies {
		if cell.HasTTFBSample {
			count++
		}
	}
	return count
}

// RouteFamilyTTFBProxyCount reports distinct proxies observed across a route
// family. It does not measure the coverage of an individual route.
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

// ExpectedRouteFutureRequests estimates demand for this exact route when
// deciding whether to accelerate its own initial exploration.
func (rt *RouteTable) ExpectedRouteFutureRequests(key, domain string, horizon time.Duration) float64 {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row, ok := rt.rows[key]
	if !ok {
		return 1
	}
	dc := row.domain(domain)
	if dc == nil {
		return 1
	}
	uses := int64(0)
	for _, cell := range dc.proxies {
		uses += cell.UseCount
	}
	if uses <= 1 || dc.firstUsed == 0 {
		return 1
	}
	elapsed := math.Max(time.Since(time.Unix(dc.firstUsed, 0)).Seconds(), 1)
	estimate := float64(uses) / elapsed * horizon.Seconds()
	return math.Max(1, math.Min(estimate, 32))
}

// ExpectedFutureRequests estimates near-term demand for sibling routes from
// their observed request rate. It is used only to budget risk pruning.
func (rt *RouteTable) ExpectedFutureRequests(domain string, horizon time.Duration) float64 {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	family := RouteFamily(domain)
	uses, first := int64(0), int64(0)
	if row := rt.rows[family]; row != nil {
		for _, dc := range row.nearby(domain) {
			if first == 0 || dc.firstUsed < first {
				first = dc.firstUsed
			}
			for _, cell := range dc.proxies {
				uses += cell.UseCount
			}
		}
	}
	if uses <= 1 || first == 0 {
		return 1
	}
	elapsed := math.Max(time.Since(time.Unix(first, 0)).Seconds(), 1)
	estimate := float64(uses) / elapsed * horizon.Seconds()
	return math.Max(1, math.Min(estimate, 32))
}

func (rt *RouteTable) UpdateExplorationRegret(key, domain, challenger string, regret float64) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.getOrCreateRow(key)
	dc := rt.getOrCreateDomainCell(row, domain)
	cell := rt.getOrCreateCell(dc, challenger)
	cell.ExplorationSamples++
	delta := regret - cell.ExplorationRegretMean
	cell.ExplorationRegretMean += delta / float64(cell.ExplorationSamples)
	cell.ExplorationRegretM2 += delta * (regret - cell.ExplorationRegretMean)
}

func (rt *RouteTable) ExplorationRisk(domain, challenger string) (ExplorationRisk, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	family := RouteFamily(domain)
	count, mean, m2 := int64(0), 0.0, 0.0
	if row := rt.rows[family]; row != nil {
		for _, dc := range row.nearby(domain) {
			cell, ok := dc.proxies[challenger]
			if !ok || cell.ExplorationSamples == 0 {
				continue
			}
			// Merge each cell's Welford accumulator without losing its within-cell variance.
			n := cell.ExplorationSamples
			delta := cell.ExplorationRegretMean - mean
			newCount := count + n
			mean += delta * float64(n) / float64(newCount)
			m2 += cell.ExplorationRegretM2 + delta*delta*float64(count*n)/float64(newCount)
			count = newCount
		}
	}
	if count == 0 {
		return ExplorationRisk{}, false
	}
	variance := 0.0
	if count > 1 {
		variance = m2 / float64(count-1)
	}
	return ExplorationRisk{Mean: mean, StdDev: math.Sqrt(variance), Samples: count}, true
}

// ProxyTTFBPrior returns a proxy's current-domain observation when available;
// otherwise it borrows observations from nearby domains under the same root.
// The current cell is deliberately preferred so mature per-target knowledge
// is never diluted by unrelated destinations.
func (rt *RouteTable) ProxyTTFBPrior(key, domain, proxy string) (TTFBPrior, bool) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	if row, ok := rt.rows[key]; ok {
		if dc := row.domain(domain); dc != nil {
			if cell, ok := dc.proxies[proxy]; ok && cell.HasTTFBSample {
				stddev := cell.Jitter
				if !cell.HasJitterSample {
					stddev = float64(cell.TTFB) * 0.15
				}
				return TTFBPrior{Mean: float64(cell.TTFB), StdDev: stddev, Samples: 1}, true
			}
		}
	}

	return rt.similarTTFBPriorLocked(key, domain, proxy, time.Time{})
}

// UpdateTTFB updates the EMA time-to-first-byte for a (key, domain, proxy)
// triple.  TTFB is measured end-to-end from dial start: it includes
// connecting to the proxy server and the protocol handshake, then the time to
// the first byte read from the target.  Jitter is updated alongside using the
// same sample: the absolute deviation of this sample from the previous TTFB
// EMA, smoothed with EMA.
func (rt *RouteTable) UpdateTTFB(key, domain, proxy string, ttfb int64) {
	rt.updateTTFB(key, domain, proxy, ttfb, false)
}

// UpdateExplorationTTFB weights challenger observations 2:1 toward history.
func (rt *RouteTable) UpdateExplorationTTFB(key, domain, proxy string, ttfb int64) {
	rt.updateTTFB(key, domain, proxy, ttfb, true)
}

func (rt *RouteTable) updateTTFB(key, domain, proxy string, ttfb int64, exploration bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.getOrCreateRow(key)
	dc := rt.getOrCreateDomainCell(row, domain)
	cell := rt.getOrCreateCell(dc, proxy)
	oldTTFB := cell.TTFB
	cell.TTFB = int64(applyObservationEMA(float64(cell.TTFB), float64(ttfb), cell.HasTTFBSample, exploration))
	cell.HasTTFBSample = true
	cell.ttfbObservedAt = time.Now()

	// Jitter = EMA of |sample - previous TTFB EMA|. On the first TTFB
	// sample there is no baseline yet (oldTTFB is 0), so skip the jitter update.
	if oldTTFB > 0 {
		deviation := float64(ttfb - oldTTFB)
		if deviation < 0 {
			deviation = -deviation
		}
		cell.Jitter = applyObservationEMA(cell.Jitter, deviation, cell.HasJitterSample, exploration)
		cell.HasJitterSample = true
	}

	cell.Dirty = true

	row.lastUsed = time.Now().Unix()
	rt.touchLRU(key)
}

// UpdatePkgLoss updates the EMA packet loss for a (key, domain, proxy) triple.
func (rt *RouteTable) UpdatePkgLoss(key, domain, proxy string, loss float64) float64 {
	return rt.updatePkgLoss(key, domain, proxy, loss, false)
}

// UpdateExplorationPkgLoss weights challenger observations 2:1 toward history.
func (rt *RouteTable) UpdateExplorationPkgLoss(key, domain, proxy string, loss float64) float64 {
	return rt.updatePkgLoss(key, domain, proxy, loss, true)
}

func (rt *RouteTable) updatePkgLoss(key, domain, proxy string, loss float64, exploration bool) float64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.getOrCreateRow(key)
	dc := rt.getOrCreateDomainCell(row, domain)
	cell := rt.getOrCreateCell(dc, proxy)
	cell.PkgLoss = applyObservationEMA(cell.PkgLoss, loss, cell.HasPkgLossSample, exploration)
	cell.HasPkgLossSample = true
	cell.Dirty = true

	row.lastUsed = time.Now().Unix()
	rt.touchLRU(key)
	return cell.PkgLoss
}

// UpdateSpeed updates the EMA speed for a (key, domain, proxy) triple.
func (rt *RouteTable) UpdateSpeed(key, domain, proxy string, speed float64) {
	rt.updateSpeed(key, domain, proxy, speed, false)
}

// UpdateExplorationSpeed weights challenger observations 2:1 toward history.
func (rt *RouteTable) UpdateExplorationSpeed(key, domain, proxy string, speed float64) {
	rt.updateSpeed(key, domain, proxy, speed, true)
}

func (rt *RouteTable) updateSpeed(key, domain, proxy string, speed float64, exploration bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.getOrCreateRow(key)
	dc := rt.getOrCreateDomainCell(row, domain)
	cell := rt.getOrCreateCell(dc, proxy)
	cell.Speed = applyObservationEMA(cell.Speed, speed, cell.HasSpeedSample, exploration)
	cell.HasSpeedSample = true
	cell.Dirty = true

	row.lastUsed = time.Now().Unix()
	rt.touchLRU(key)
}

// IncrementUseCount records a successful dial and gradually reduces its penalty.
// Establishment alone does not prove that the connection can serve traffic.
func (rt *RouteTable) IncrementUseCount(key, domain, proxy string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.getOrCreateRow(key)
	dc := rt.getOrCreateDomainCell(row, domain)
	cell := rt.getOrCreateCell(dc, proxy)
	cell.UseCount++
	cell.FailedCount = math.Max(cell.FailedCount-0.2, 0)
	cell.Dirty = true

	row.lastUsed = time.Now().Unix()
	rt.touchLRU(key)
}

// PreRankLatency sorts proxies by latency.  When key is non-empty only that
// key's domain samples are used (falling back to healthCheckLatency),
// preventing the first target's winner from biasing later probes via
// cross-domain aggregation.  key == "" preserves the legacy cross-row,
// cross-domain mean.  Sort is stable.
func (rt *RouteTable) PreRankLatency(proxies []string, healthCheckLatency func(string) uint16, key, domain string) []string {
	rt.mu.RLock()
	defer rt.mu.RUnlock()

	meanLatency := make(map[string]float64, len(proxies))

	fallbackLatency := func(proxy string) float64 {
		if healthCheckLatency != nil {
			return float64(healthCheckLatency(proxy))
		}
		return 1e9
	}

	if key != "" {
		// Per-(key,domain): only use that specific domain's data
		row, ok := rt.rows[key]
		var dc *domainCell
		if ok {
			dc = row.domain(domain)
		}
		hasKeyData := false
		for _, proxy := range proxies {
			if dc != nil {
				if cell, cOk := dc.proxies[proxy]; cOk && cell.HasLatencySample {
					meanLatency[proxy] = float64(cell.Latency)
					hasKeyData = true
					continue
				}
			}
			meanLatency[proxy] = fallbackLatency(proxy)
		}
		// With no per-key data every proxy ties at the health-check fallback
		// (~0 ms on localhost), so shuffle to give each a fair first-batch slot.
		if !hasKeyData {
			result := make([]string, len(proxies))
			copy(result, proxies)
			rand.Shuffle(len(result), func(i, j int) {
				result[i], result[j] = result[j], result[i]
			})
			return result
		}
	} else {
		// Cross-row, cross-domain mean (legacy — used when no key is available)
		type sumCount struct {
			sum   int64
			count int
		}
		stats := make(map[string]*sumCount, len(proxies))
		for _, proxy := range proxies {
			stats[proxy] = &sumCount{}
		}

		for _, row := range rt.rows {
			for _, dc := range row.domains() {

				for _, proxy := range proxies {
					if cell, cOk := dc.proxies[proxy]; cOk && cell.HasLatencySample {
						s := stats[proxy]
						s.sum += cell.Latency
						s.count++
					}
				}
			}
		}

		for proxy, sc := range stats {
			if sc.count > 0 {
				meanLatency[proxy] = float64(sc.sum) / float64(sc.count)
			} else {
				meanLatency[proxy] = fallbackLatency(proxy)
			}
		}
	}

	// Stable sort
	result := make([]string, len(proxies))
	copy(result, proxies)
	sort.SliceStable(result, func(i, j int) bool {
		return meanLatency[result[i]] < meanLatency[result[j]]
	})

	return result
}

// RankByScore sorts proxies for a route key's domain. Once the domain has
// any TTFB sample it normally switches to TTFB-first ranking:
//   - proxies with a TTFB sample are ranked first, scored with TTFB replacing
//     latency as the response-time term; at most MaxTTFBProxiesPerRank of them
//     survive (the top-scored ones), so a crowded TTFB group cannot crowd out
//     the latency-ranked fallbacks;
//   - proxies without a TTFB sample whose measured dial latency already exceeds
//     the domain's minimum TTFB are skipped; the rest are ranked after the TTFB
//     group. URL-test delay is only a ranking fallback, never a pruning bound.
//
// With no TTFB sample at all (cold start for this domain) it falls back to
// latency-derived scores as before.
func (rt *RouteTable) RankByScore(proxies []string, urlTestDelay func(string) uint16, key, domain string) []string {
	rt.mu.RLock()
	defer rt.mu.RUnlock()

	row, rowOK := rt.rows[key]
	var dc *domainCell
	if rowOK {
		dc = row.domain(domain)
	}

	// minTTFB is the smallest TTFB EMA among proxies with a sample in this domain.
	var minTTFB int64
	hasTTFB := false
	if dc != nil {
		for _, cell := range dc.proxies {
			if cell.HasTTFBSample {
				if !hasTTFB || cell.TTFB < minTTFB {
					minTTFB = cell.TTFB
					hasTTFB = true
				}
			}
		}
	}

	type candidate struct {
		name  string
		score float64
		ttfb  bool
	}
	cands := make([]candidate, 0, len(proxies))

	for _, proxy := range proxies {
		var cell *proxyCell
		if dc != nil {
			if c, ok := dc.proxies[proxy]; ok {
				cell = c
			}
		}

		// TTFB group: rank by a score whose response-time term is TTFB.
		if cell != nil && cell.HasTTFBSample {
			cands = append(cands, candidate{
				name:  proxy,
				score: calculateScore(cell.TTFB, cell.Speed, cell.PkgLoss, cell.FailedCount, cell.Jitter),
				ttfb:  true,
			})
			continue
		}

		// No TTFB sample: use the dial-latency EMA when the cell has data,
		// otherwise use URL-test only to order cold candidates. A failed-only
		// cell keeps rankingDelay 0 so its failure penalty drives it back.
		var rankingDelay int64
		var speed, pkgLoss, failedCount, jitter float64
		if cell != nil && cell.hasData() {
			rankingDelay = cell.Latency
			speed = cell.Speed
			pkgLoss = cell.PkgLoss
			failedCount = cell.FailedCount
			jitter = cell.Jitter
		} else if urlTestDelay != nil {
			if delay := urlTestDelay(proxy); delay != 0 && delay != 0xffff {
				rankingDelay = int64(delay)
			}
		}

		// Only a measured dial latency can bound this proxy's first-byte time.
		// The URL-test fallback includes a request to another target and
		// must never be used as a pruning bound.
		if hasTTFB && cell != nil && cell.HasLatencySample && cell.Latency > minTTFB {
			continue
		}

		cands = append(cands, candidate{
			name:  proxy,
			score: calculateScore(rankingDelay, speed, pkgLoss, failedCount, jitter),
			ttfb:  false,
		})
	}

	sort.SliceStable(cands, func(i, j int) bool {
		if cands[i].ttfb != cands[j].ttfb {
			return cands[i].ttfb // TTFB group first
		}
		return cands[i].score > cands[j].score
	})

	// Only the top MaxTTFBProxiesPerRank TTFB proxies survive. The sort put
	// the TTFB group first (score-descending), so skipping past the first N
	// TTFB candidates keeps exactly the highest-scored TTFB proxies.
	result := make([]string, 0, len(cands))
	ttfbKept := 0
	for _, c := range cands {
		if c.ttfb {
			if ttfbKept >= MaxTTFBProxiesPerRank {
				continue
			}
			ttfbKept++
		}
		result = append(result, c.name)
	}
	return result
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

// ProxyFailedCount returns the failedCount recorded for a proxy within a
// specific route key's domain, or 0 when the row, domain or proxy has no
// record.  It backs discovery ordering (exploreOrder) so a proxy that has
// only failed for this (key, domain) — and thus has no sample and is absent
// from the UseCount-weighted proxyAttrs aggregation — is still deferred to
// the end of the probe batch.
func (rt *RouteTable) ProxyFailedCount(key, domain, proxy string) float64 {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	row, ok := rt.rows[key]
	if !ok {
		return 0
	}
	dc := row.domain(domain)
	if dc == nil {
		return 0
	}
	cell, ok := dc.proxies[proxy]
	if !ok {
		return 0
	}
	return cell.FailedCount
}

// MarkFailed penalizes a proxy within a route key's domain and, when that
// domain's best points at it, clears the domain's best/tcpProbed so it
// re-discovers.  FailedCount is domain-scoped: a failure on one domain no
// longer degrades the proxy's score on unrelated domains sharing the same
// ASN row.
func (rt *RouteTable) MarkFailed(key, proxy, domain string, penalty float64) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row, ok := rt.rows[key]
	if !ok {
		return
	}
	dc := rt.getOrCreateDomainCell(row, domain)
	cell := rt.getOrCreateCell(dc, proxy)
	cell.FailedCount = math.Min(cell.FailedCount+penalty, maxFailedCount)
	cell.Dirty = true

	if dc.tcpBestProxy == proxy {
		dc.tcpBestProxy = ""
		rt.nextBestGeneration++
		dc.bestGeneration = rt.nextBestGeneration
		dc.downloadPreferredUntil = time.Time{}
		dc.tcpProbed = false
		row.rowDirty = true
	}
}

// MarkUDPFailed records the shared quality penalty and clears only UDP routing
// state. A UDP failure must not invalidate a separately learned TCP best.
func (rt *RouteTable) MarkUDPFailed(key, proxy, domain string, penalty float64) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row, ok := rt.rows[key]
	if !ok {
		return
	}
	dc := rt.getOrCreateDomainCell(row, domain)
	cell := rt.getOrCreateCell(dc, proxy)
	cell.FailedCount = math.Min(cell.FailedCount+penalty, maxFailedCount)
	cell.Dirty = true
	if dc.udpBestProxy == proxy {
		dc.udpBestProxy = ""
		row.rowDirty = true
	}
}

// DecayFailedCounts reduces every cell's FailedCount by 0.1 (floor 0) across all
// rows and domains. Cells that change are marked dirty so they are persisted
// on the next cycle.
func (rt *RouteTable) DecayFailedCounts() int {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	dirtyCount := 0
	for _, row := range rt.rows {
		for _, dc := range row.domains() {

			for _, cell := range dc.proxies {
				if cell.FailedCount > 0 {
					cell.FailedCount = math.Max(0, cell.FailedCount-0.1)
					cell.Dirty = true
					dirtyCount++
				}
			}
		}
	}
	return dirtyCount
}

// SnapshotAndClearDirty atomically snapshots all dirty cells and clears them
// in a single lock window. Returns a deep copy of each cell's persisted fields
// so the caller can serialize without holding the lock and without risk of
// data races with concurrent writers.
//
// The map key is "{routeKey}\x00{domain}\x00{proxyName}".
func (rt *RouteTable) SnapshotAndClearDirty() map[string]PersistedCell {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	snapshot := make(map[string]PersistedCell)
	for key, row := range rt.rows {
		for _, dc := range row.domains() {
			domain := dc.domainName
			for _, cell := range dc.proxies {
				if cell.Dirty {
					row.rowDirty = true
					cellKey := key + "\x00" + domain + "\x00" + cell.Name
					snapshot[cellKey] = PersistedCell{
						Latency:          cell.Latency,
						TTFB:             cell.TTFB,
						PkgLoss:          cell.PkgLoss,
						Speed:            cell.Speed,
						Jitter:           cell.Jitter,
						UseCount:         cell.UseCount,
						FailedCount:      cell.FailedCount,
						HasLatencySample: cell.HasLatencySample,
						HasTTFBSample:    cell.HasTTFBSample,
						HasPkgLossSample: cell.HasPkgLossSample,
						HasSpeedSample:   cell.HasSpeedSample,
						HasJitterSample:  cell.HasJitterSample,
					}
					cell.Dirty = false
				}
			}
		}
	}
	return snapshot
}

// MarkDirty sets the dirty flag on a cell so it will be included in the next
// periodic persist cycle.  Unlike RestoreRow, it does not touch cell data,
// LRU order, or the Score field.
func (rt *RouteTable) MarkDirty(key, domain, proxy string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row, ok := rt.rows[key]
	if !ok {
		return
	}
	dc := row.domain(domain)
	if dc == nil {
		return
	}
	cell, ok := dc.proxies[proxy]
	if !ok {
		return
	}
	cell.Dirty = true
}

// PersistedCell is the JSON-serializable form of a proxyCell meant for DB storage.
type PersistedCell struct {
	Latency     int64   `json:"latency"`
	TTFB        int64   `json:"ttfb"`
	PkgLoss     float64 `json:"pkg_loss"`
	Speed       float64 `json:"speed"`
	Jitter      float64 `json:"jitter"`
	UseCount    int64   `json:"use_count"`
	FailedCount float64 `json:"failed_count"`

	HasLatencySample bool `json:"has_latency_sample"`
	HasTTFBSample    bool `json:"has_ttfb_sample"`
	HasPkgLossSample bool `json:"has_pkg_loss_sample"`
	HasSpeedSample   bool `json:"has_speed_sample"`
	HasJitterSample  bool `json:"has_jitter_sample"`
}

// RestoreRow restores a per-(key,domain,proxy) cell from previously persisted
// data.  The restored cell has dirty=false so it won't be flushed until modified.
func (rt *RouteTable) RestoreRow(key, domain, proxy string, pc PersistedCell) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.rows[key]
	if row == nil {
		return
	}
	dc := row.domain(domain)
	if dc == nil {
		return
	}
	cell := rt.getOrCreateCell(dc, proxy)
	cell.Latency = pc.Latency
	cell.TTFB = pc.TTFB
	cell.PkgLoss = pc.PkgLoss
	cell.Speed = pc.Speed
	cell.Jitter = pc.Jitter
	cell.UseCount = pc.UseCount
	cell.FailedCount = pc.FailedCount
	cell.HasLatencySample = pc.HasLatencySample
	cell.HasTTFBSample = pc.HasTTFBSample
	cell.HasPkgLossSample = pc.HasPkgLossSample
	cell.HasSpeedSample = pc.HasSpeedSample
	cell.HasJitterSample = pc.HasJitterSample
	cell.Score = calculateScore(cell.Latency, cell.Speed, cell.PkgLoss, cell.FailedCount, cell.Jitter)
	cell.Dirty = false

}

// PersistedDomain is the JSON-serializable form of a domainCell's routing
// state (bestProxy, tcpProbed).
type PersistedDomain struct {
	Proxies        []string `json:"proxies"`
	TCPBestProxy   string   `json:"tcp_best_proxy,omitempty"`
	UDPBestProxy   string   `json:"udp_best_proxy,omitempty"`
	TCPEvaluatedAt int64    `json:"tcp_evaluated_at,omitempty"`
	UDPEvaluatedAt int64    `json:"udp_evaluated_at,omitempty"`
	TCPProbed      bool     `json:"tcp_probed"`
}

// PersistedRow records the authoritative domains and proxy leaves of a root.
type PersistedRow struct {
	Domains map[string]PersistedDomain `json:"domains"`
}

// PersistedTable identifies the authoritative live row set. Individual row
// records are update-based and can outlive an in-memory LRU eviction.
type PersistedTable struct {
	Rows []string `json:"rows"`
}

// SnapshotAndClearTableMeta returns the current live row set when row
// membership changed since the last snapshot.
func (rt *RouteTable) SnapshotAndClearTableMeta() (PersistedTable, bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if !rt.tableDirty {
		return PersistedTable{}, false
	}
	rows := append([]string(nil), rt.lruOrder...)
	rt.tableDirty = false
	return PersistedTable{Rows: rows}, true
}

func (rt *RouteTable) MarkTableDirty() {
	rt.mu.Lock()
	rt.tableDirty = true
	rt.mu.Unlock()
}

// RestoreRowMeta restores a row's per-domain routing state (bestProxy,
// tcpProbed) from previously persisted data.  The restored row is marked clean
// so it won't be flushed until its state actually changes.
func (rt *RouteTable) RestoreRowMeta(key string, pr PersistedRow) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row := rt.getOrCreateRow(key)
	now := time.Now().Unix()

	domains := make([]string, 0, len(pr.Domains))
	for domain := range pr.Domains {
		domains = append(domains, domain)
	}
	sort.Strings(domains)
	for _, domain := range domains {
		pd := pr.Domains[domain]
		cell := rt.getOrCreateDomainCell(row, domain)
		cell.tcpBestProxy = pd.TCPBestProxy
		cell.udpBestProxy = pd.UDPBestProxy
		cell.tcpProbed = pd.TCPProbed
		cell.tcpEvaluatedAt = pd.TCPEvaluatedAt
		cell.udpEvaluatedAt = pd.UDPEvaluatedAt
	}

	row.rowDirty = false
	row.lastUsed = now
}

// SnapshotAndClearDirtyRows atomically snapshots all rows whose routing state
// changed and clears their dirty flag in a single lock window.  Returns a deep
// copy of each row's per-domain persisted fields so the caller can serialize
// without holding the lock.  The map key is the route key.
func (rt *RouteTable) SnapshotAndClearDirtyRows() map[string]PersistedRow {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	snapshot := make(map[string]PersistedRow)
	for key, row := range rt.rows {
		if row.rowDirty {
			cells := row.domains()
			domains := make(map[string]PersistedDomain, len(cells))
			for _, cell := range cells {
				proxies := make([]string, 0, len(cell.proxies))
				for _, proxy := range cell.proxyOrder {
					if leaf := cell.proxies[proxy]; leaf != nil && (leaf.Dirty || leaf.hasData() || leaf.UseCount > 0) {
						proxies = append(proxies, proxy)
					}
				}
				domains[cell.domainName] = PersistedDomain{
					Proxies:        proxies,
					TCPBestProxy:   cell.tcpBestProxy,
					UDPBestProxy:   cell.udpBestProxy,
					TCPEvaluatedAt: cell.tcpEvaluatedAt,
					UDPEvaluatedAt: cell.udpEvaluatedAt,
					TCPProbed:      cell.tcpProbed,
				}
			}
			snapshot[key] = PersistedRow{Domains: domains}
			row.rowDirty = false
		}
	}
	return snapshot
}

// MarkRowDirty sets the dirty flag on a row so its routing state will be
// persisted on the next cycle.  Unlike RestoreRowMeta, it does not touch the
// row's state, LRU order, or lastUsed.
func (rt *RouteTable) MarkRowDirty(key string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	row, ok := rt.rows[key]
	if !ok {
		return
	}
	row.rowDirty = true
}

// RemoveProxy removes a proxy from all rows (e.g., when it leaves the provider).
func (rt *RouteTable) RemoveProxy(name string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for _, row := range rt.rows {
		for _, dc := range row.domains() {

			delete(dc.proxies, name)
			for i, proxyName := range dc.proxyOrder {
				if proxyName == name {
					dc.proxyOrder = append(dc.proxyOrder[:i], dc.proxyOrder[i+1:]...)
					break
				}
			}
			if dc.tcpBestProxy == name {
				dc.tcpBestProxy = ""
				rt.nextBestGeneration++
				dc.bestGeneration = rt.nextBestGeneration
				dc.downloadPreferredUntil = time.Time{}
				dc.tcpProbed = false
				row.rowDirty = true
			}
			if dc.udpBestProxy == name {
				dc.udpBestProxy = ""
				row.rowDirty = true
			}
		}
	}
	delete(rt.proxyAttrs, name)
}

// SetProxyAttrs stores the per-proxy aggregation backing the proxy-wise score
// component.  The aggregation is computed externally (AggregateByProxy) and
// pushed back so scoring stays group-local.  Proxies that vanish from the
// table are dropped so stale entries don't linger.
func (rt *RouteTable) SetProxyAttrs(attrs map[string]ProxyAttributes) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.proxyAttrs = attrs
}

// ProxyAttrsSnapshot returns a copy of the current per-proxy aggregation.
func (rt *RouteTable) ProxyAttrsSnapshot() map[string]ProxyAttributes {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	snap := make(map[string]ProxyAttributes, len(rt.proxyAttrs))
	for k, v := range rt.proxyAttrs {
		snap[k] = v
	}
	return snap
}

// Len returns the current number of rows in the table.
func (rt *RouteTable) Len() int {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	return len(rt.rows)
}

// Snapshot returns a read-only deep copy of the full table sorted by LastUsed descending.
func (rt *RouteTable) Snapshot(groupName string) TableSnapshot {
	rt.mu.RLock()
	defer rt.mu.RUnlock()

	rows := make([]RowSnapshot, 0, len(rt.rows))
	for _, row := range rt.rows {
		cells := row.domains()
		domains := make([]DomainSnapshot, 0, len(cells))
		var bestBestProxy string
		var bestTCPProbed bool
		var bestLastUsed int64 = -1
		for _, dc := range cells {
			proxies := make(map[string]ProxyRecord, len(dc.proxies))
			for _, cell := range dc.proxies {
				proxies[cell.Name] = ProxyRecord{
					Name:     cell.Name,
					UseCount: cell.UseCount,
					Attributes: ProxyAttributes{
						PkgLoss:     cell.PkgLoss,
						Latency:     cell.Latency,
						TTFB:        cell.TTFB,
						Speed:       cell.Speed,
						Score:       cell.Score,
						FailedCount: cell.FailedCount,
						Jitter:      cell.Jitter,
					},
				}
			}
			domains = append(domains, DomainSnapshot{
				Name:         dc.domainName,
				BestProxy:    dc.tcpBestProxy,
				UDPBestProxy: dc.udpBestProxy,
				TCPProbed:    dc.tcpProbed,
				LastUsed:     dc.lastUsed,
				Proxies:      proxies,
			})
			if dc.tcpBestProxy != "" && dc.lastUsed > bestLastUsed {
				bestLastUsed = dc.lastUsed
				bestBestProxy = dc.tcpBestProxy
				bestTCPProbed = dc.tcpProbed
			}
		}
		sort.Slice(domains, func(i, j int) bool {
			return domains[i].LastUsed > domains[j].LastUsed
		})

		// BestProxy/TCPProbed at the row level reflect the most-recently-used
		// domain that has a best, kept for display compatibility.  The
		// authoritative per-domain state lives in Domains.
		rows = append(rows, RowSnapshot{
			Key:       row.key,
			BestProxy: bestBestProxy,
			TCPProbed: bestTCPProbed,
			LastUsed:  row.lastUsed,
			Domains:   domains,
		})
	}

	sort.Slice(rows, func(i, j int) bool {
		return rows[i].LastUsed > rows[j].LastUsed
	})

	return TableSnapshot{
		Group:    groupName,
		RowCount: len(rows),
		Rows:     rows,
	}
}

// DebugDumpRow returns a debug string of a single row's domains and, within
// each domain, its own proxy metrics.
func (rt *RouteTable) DebugDumpRow(key string) string {
	rt.mu.RLock()
	defer rt.mu.RUnlock()

	row, ok := rt.rows[key]
	if !ok || len(row.domains()) == 0 {
		return fmt.Sprintf("key=%s domains=<empty>", key)
	}

	domains := row.domains()
	domainNames := make([]string, 0, len(domains))
	for _, dc := range domains {
		domainNames = append(domainNames, dc.domainName)
	}
	sort.Strings(domainNames)

	type entry struct {
		name    string
		latency int64
		ttfb    int64
		use     int64
		fail    float64
		loss    float64
		jitter  float64
		speed   float64
		score   float64
	}

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("key=%s domains=[", key))
	for i, d := range domainNames {
		dc := row.domain(d)
		if i > 0 {
			sb.WriteString(" ")
		}

		entries := make([]entry, 0, len(dc.proxies))
		for _, cell := range dc.proxies {
			entries = append(entries, entry{
				name:    cell.Name,
				latency: cell.Latency,
				ttfb:    cell.TTFB,
				use:     cell.UseCount,
				fail:    cell.FailedCount,
				loss:    cell.PkgLoss,
				jitter:  cell.Jitter,
				speed:   cell.Speed,
				score:   cell.Score,
			})
		}
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].latency != entries[j].latency {
				return entries[i].latency < entries[j].latency
			}
			return entries[i].name < entries[j].name
		})

		var pb strings.Builder
		for j, e := range entries {
			if j > 0 {
				pb.WriteString(",")
			}
			pb.WriteString(fmt.Sprintf("%s(lat=%d,ttfb=%d,use=%d,fail=%.1f,loss=%.3f,jit=%.1f,spd=%.0f,score=%.4f)",
				e.name, e.latency, e.ttfb, e.use, e.fail, e.loss, e.jitter, e.speed, e.score))
		}

		sb.WriteString(fmt.Sprintf("%s(tcpBest=%s,udpBest=%s,tcpProbed=%v,proxies=[%s])", d, dc.tcpBestProxy, dc.udpBestProxy, dc.tcpProbed, pb.String()))
	}
	sb.WriteString("]")
	return sb.String()
}
