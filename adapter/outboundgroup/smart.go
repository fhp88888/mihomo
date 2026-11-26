package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/smart/tcpstats"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
)

const (
	cleanupInterval       = 120 * time.Minute
	smartPersistBatchSize = 256
)

type SmartOption struct {
	PolicyPriority string  `group:"policy-priority,omitempty"` // retained for config compatibility; intentionally ignored
	UseLightGBM    bool    `group:"uselightgbm,omitempty"`
	CollectData    bool    `group:"collectdata,omitempty"`
	SampleRate     float64 `group:"sample-rate,omitempty"`
}

type Smart struct {
	*GroupBase

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	configName     string
	selected       string
	testUrl        string
	expectedStatus string
	disableUDP     bool

	// New in-memory routing components
	routeTable      *smart.RouteTable
	raceCoordinator *smartRaceCoordinator

	// per-proxy aggregation (5-min weighted average across the route table)
	proxyAggMu sync.RWMutex
	proxyAgg   smart.ProxyAggregation

	sampleRate  float64
	useLightGBM bool // retained for config parsing, no-op in new impl
	collectData bool // retained for config parsing, no-op in new impl

	exitWatch         *smart.ExitWatcher
	domainAvoid       smart.DomainAvoidance
	store             *smart.Store
	probeThrottle     smart.ProbeThrottle
	responseMu        sync.Mutex
	responseWG        sync.WaitGroup
	responseClosed    bool
	explorationMu     sync.Mutex
	explorationRoutes map[explorationRouteKey]*businessExplorationState
	doubtTrials       []time.Time // group-wide business exploration budget
	lossSampler       tcpstats.LossSampler
	failureTracker    smartFailureTracker
	priorModel        smartPriorModel
	trace             smartTraceWindow
}

func getConfigFilename() string {
	configFile := C.Path.Config()
	baseName := filepath.Base(configFile)
	filename := strings.TrimSuffix(baseName, filepath.Ext(baseName))
	return filename
}

func NewSmart(option GroupCommonOption, smartOption SmartOption, emptyFallback C.Proxy, providers []provider.ProxyProvider) (*Smart, error) {
	if smartOption.SampleRate != 0 && (smartOption.SampleRate <= 0 || smartOption.SampleRate > 1 || math.IsNaN(smartOption.SampleRate)) {
		return nil, fmt.Errorf("sample-rate must be in (0, 1], or 0 for the default 1")
	}
	if option.URL == "" {
		option.URL = C.DefaultTestURL
	}

	configName := getConfigFilename()

	routeTable := smart.NewRouteTable(smart.DefaultMaxRows)

	s := &Smart{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:           option.Name,
			Type:           C.Smart,
			Hidden:         option.Hidden,
			Icon:           option.Icon,
			Filter:         option.Filter,
			ExcludeFilter:  option.ExcludeFilter,
			ExcludeType:    option.ExcludeType,
			TestTimeout:    option.TestTimeout,
			MaxFailedTimes: option.MaxFailedTimes,
			EmptyFallback:  emptyFallback,
			Providers:      providers,
		}),
		testUrl:        option.URL,
		expectedStatus: option.ExpectedStatus,
		configName:     configName,
		disableUDP:     option.DisableUDP,
		sampleRate:     1,
		useLightGBM:    smartOption.UseLightGBM,
		collectData:    smartOption.CollectData,

		routeTable:      routeTable,
		raceCoordinator: newSmartRaceCoordinator(),
	}

	if smartOption.SampleRate > 0 && smartOption.SampleRate <= 1 {
		s.sampleRate = smartOption.SampleRate
	}

	// Restore persisted route table cells from the database.
	s.restoreRouteTable(routeTable, configName)

	s.InitSmart()

	return s, nil
}

// restoreRouteTable loads persisted route cells and per-row routing state
// (best proxy, tcp-probed flag) from the bbolt store into the in-memory route
// table.  Cells and rows that were loaded are marked clean so the periodic
// flush won't re-persist them until they actually change.
func (s *Smart) restoreRouteTable(rt *smart.RouteTable, configName string) {
	store := cachefile.GetSmartStore()
	if store == nil {
		return
	}

	rawRows, err := store.LoadRouteRows(configName, s.Name())
	if err != nil {
		return
	}
	var catalog smart.PersistedTable
	if json.Unmarshal(rawRows[smart.RouteTableMetaKey], &catalog) != nil {
		return
	}
	rows := make(map[string]smart.PersistedRow, len(catalog.Rows))
	for _, key := range catalog.Rows {
		var row smart.PersistedRow
		if json.Unmarshal(rawRows[key], &row) == nil {
			rows[key] = row
			rt.RestoreRowMeta(key, row)
		}
	}
	err = store.WalkRouteCells(configName, s.Name(), func(keyProxy string, data []byte) {
		parts := strings.SplitN(keyProxy, "/", 3)
		if len(parts) != 3 || !shouldRestoreRouteCell(rows, parts[0], parts[1], parts[2]) {
			return
		}
		var cell smart.PersistedCell
		if json.Unmarshal(data, &cell) == nil {
			rt.RestoreRow(parts[0], parts[1], parts[2], cell)
		}
	})
	if err != nil {
		log.Debugln("[Smart] Failed to scan persisted route data for group [%s]: %v", s.Name(), err)
	}
}

func shouldRestoreRouteCell(rows map[string]smart.PersistedRow, key, domain, proxy string) bool {
	for _, name := range rows[key].Domains[domain].Proxies {
		if name == proxy {
			return true
		}
	}
	return false
}

func (s *Smart) GetConfigFilename() string {
	return s.configName
}

func (s *Smart) InitSmart() {
	s.store = cachefile.GetSmartStore()
	s.ctx, s.cancel = context.WithCancel(context.Background())

	s.exitWatch = smart.NewExitWatcher(smart.ExitWatcherOptions{Name: s.Name(), Config: s.configName, Store: s.store, ValidNode: func(node string) bool {
		for _, p := range s.GetProxies(false) {
			if p.Name() == node {
				return true
			}
		}
		return false
	}})

	// Periodic route table persistence: every 10 minutes, iterate the route
	// table and enqueue dirty cells to the bbolt batch queue.
	s.startTimedTask(10*time.Minute, 10*time.Minute, "Route table persistence", s.persistRouteTable, false)
	s.startTimedTask(10*time.Minute, 10*time.Minute, "FailedCount decay", s.decayFailedCounts, false)
	s.startTimedTask(10*time.Minute, cleanupInterval, "Group orphaned nodes clean up", s.cleanupOrphanedNodeCache, false)
	s.startTimedTask(1*time.Minute, 1*time.Minute, "Proxy aggregation", s.aggregateProxies, false)
	s.startTimedTask(1*time.Minute, 1*time.Minute, "Host response recovery", s.checkHostStatus, false)
	s.startTimedTask(smartTraceInterval, smartTraceInterval, "Trace summary", s.logTraceSummary, false)
}

// ── Public proxy methods ────────────────────────────────────

func (s *Smart) DialContext(ctx context.Context, metadata *C.Metadata) (conn C.Conn, err error) {
	s.trace.update(func(data *smartTraceSummary) { data.connections++ })
	defer func() {
		if err != nil && !s.ignoreFirstReadFailure(err) {
			s.trace.update(func(data *smartTraceSummary) { data.failures++ })
		}
	}()
	if metadata.SmartTarget == "" {
		metadata.SmartTarget = routeDomain(metadata)
	}
	return s.tcpRoute(ctx, metadata)
}

func (s *Smart) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	if metadata.SmartTarget == "" {
		metadata.SmartTarget = routeDomain(metadata)
	}
	return s.udpRoute(ctx, metadata)
}

func (s *Smart) Unwrap(metadata *C.Metadata, touch bool) C.Proxy {
	proxies := s.GetProxies(touch)
	if len(proxies) == 0 {
		return s.EmptyFallback()
	}

	if metadata == nil {
		return proxies[0]
	}

	if s.selected != "" {
		for _, p := range proxies {
			if p.Name() == s.selected {
				return p
			}
		}
	}

	proxies = s.responseCandidates(metadata, proxies)
	if len(proxies) == 0 {
		return s.EmptyFallback()
	}

	if metadata.SmartTarget == "" {
		metadata.SmartTarget = routeDomain(metadata)
	}
	key := routeKey(metadata)
	domain := routeDomain(metadata)
	if bestName, ok := s.routeTable.GetBestProxyIfFresh(key, domain, smartBestProxyFreshness); ok {
		for _, p := range proxies {
			if p.Name() == bestName && p.AliveForTestUrl(s.testUrl) {
				return p
			}
		}
	}

	// Fallback: rank by score
	names := make([]string, 0, len(proxies))
	for _, p := range proxies {
		if p.AliveForTestUrl(s.testUrl) {
			names = append(names, p.Name())
		}
	}
	if len(names) == 0 {
		return proxies[0]
	}
	s.routeTable.RefreshScores(key, domain, names)
	ranked := s.routeTable.RankByScore(names, s.lastDelayOf(proxies), key, domain)

	for _, name := range ranked {
		for _, p := range proxies {
			if p.Name() == name {
				return p
			}
		}
	}

	// ranked is empty (all alive proxies were dropped, e.g. latency > min TTFB):
	// fall back to the first alive proxy rather than a possibly-dead proxies[0].
	for _, name := range names {
		for _, p := range proxies {
			if p.Name() == name {
				return p
			}
		}
	}

	return proxies[0]
}

func (s *Smart) IsL3Protocol(metadata *C.Metadata) bool {
	return s.Unwrap(metadata, false).IsL3Protocol(metadata)
}

func (s *Smart) SupportUDP() bool {
	return !s.disableUDP
}

func (s *Smart) Set(name string) error {
	var p C.Proxy
	for _, proxy := range s.GetProxies(false) {
		if proxy.Name() == name {
			p = proxy
			break
		}
	}

	if p == nil {
		return errors.New("proxy not exist")
	}

	s.ForceSet(name)
	return nil
}

func (s *Smart) ForceSet(name string) {
	s.selected = name
}

func (s *Smart) Now() string {
	if s.selected != "" {
		for _, p := range s.GetProxies(false) {
			if p.Name() == s.selected {
				return p.Name()
			}
		}
		s.selected = ""
	}

	return "Smart - Select"
}

func (s *Smart) MarshalJSON() ([]byte, error) {
	proxies := s.GetProxies(false)
	all := make([]string, len(proxies))
	for i, proxy := range proxies {
		all[i] = proxy.Name()
	}

	return json.Marshal(map[string]any{
		"type":            s.Type().String(),
		"now":             s.Now(),
		"all":             all,
		"testUrl":         s.testUrl,
		"expectedStatus":  s.expectedStatus,
		"fixed":           s.selected,
		"hidden":          s.Hidden(),
		"icon":            s.Icon(),
		"emptyFallback":   s.EmptyFallback().Name(),
		"policy-priority": "",
		"useLightGBM":     s.useLightGBM,
		"collectData":     s.collectData,
		"sampleRate":      s.sampleRate,
	})

}

func (s *Smart) Providers() []provider.ProxyProvider {
	return s.providers
}

func (s *Smart) Proxies() []C.Proxy {
	return s.GetProxies(false)
}

func (s *Smart) Touch() {
	s.GetProxies(true)
}

func (s *Smart) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (map[string]uint16, error) {
	return s.GroupBase.URLTest(ctx, url, expectedStatus)
}

// ── REST API ────────────────────────────────────────────────

// RouteTableSnapshot returns a read-only snapshot of the route table for the REST API.
func (s *Smart) RouteTableSnapshot() smart.TableSnapshot {
	return s.routeTable.Snapshot(s.Name())
}

// ProxyAggregationSnapshot returns the latest per-proxy aggregation for the REST API.
func (s *Smart) ProxyAggregationSnapshot() smart.ProxyAggregation {
	s.proxyAggMu.RLock()
	defer s.proxyAggMu.RUnlock()
	return s.proxyAgg
}

// NodeRankingSnapshot returns the "most used" proxy ranking for the REST API,
// derived from the route table's per-proxy UseCount aggregation.  The result
// keeps the legacy NodeRank shape so the /weights endpoint contract is
// unchanged while its data now comes from the in-memory route table.
func (s *Smart) NodeRankingSnapshot() smart.NodeRank {
	return smart.BuildNodeRanking(s.routeTable.AggregateByProxy().Proxies)
}

// aggregateProxies recomputes the per-proxy aggregation from the current
// route table and stores it for the REST API.
func (s *Smart) aggregateProxies() {
	agg := s.routeTable.AggregateByProxy()
	agg.Group = s.Name()

	s.proxyAggMu.Lock()
	s.proxyAgg = agg
	s.proxyAggMu.Unlock()

	log.Debugln("[Smart] Proxy aggregation updated for group [%s]: %d proxies", s.Name(), agg.Count)
}

// ── Lifecycle ───────────────────────────────────────────────

func (s *Smart) Close() error {
	s.responseMu.Lock()
	s.responseClosed = true
	s.responseMu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}

	s.wg.Wait()
	s.responseWG.Wait()
	if s.exitWatch != nil {
		s.exitWatch.Close()
	}

	// Close the probe coordinator first so that all in-flight dials
	// and drain goroutines finish before the final persistence pass.
	// This ensures drain-produced latency updates are included in the
	// final snapshot.
	if s.raceCoordinator != nil {
		s.raceCoordinator.Close()
	}

	s.failureTracker.mu.Lock()
	s.failureTracker.pending = nil
	s.failureTracker.loss = nil
	s.failureTracker.mu.Unlock()

	// Final persistence: snapshot remaining dirty cells and force-write
	// the global queue so that small route tables (< batch threshold)
	// are not lost on shutdown or config reload.
	s.persistRouteTable()
	var flushErr error
	if store := cachefile.GetSmartStore(); store != nil {
		flushErr = store.FlushQueue(true)
	}

	return flushErr
}

// ── Background tasks ────────────────────────────────────────

// startTimedTask runs a periodic task after tunnel is running.
func (s *Smart) startTimedTask(initialDelay, interval time.Duration, taskName string, task func(), runOnce bool) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()

		waitTicker := time.NewTicker(100 * time.Millisecond)
		for tunnel.Status() != tunnel.Running {
			select {
			case <-waitTicker.C:
			case <-s.ctx.Done():
				waitTicker.Stop()
				return
			}
		}
		waitTicker.Stop()

		select {
		case <-time.After(initialDelay):
		case <-s.ctx.Done():
			return
		}

		if tunnel.Status() == tunnel.Running {
			task()
		}

		if runOnce {
			log.Debugln("[Smart] Task [%s] completed", taskName)
			return
		}

		log.Debugln("[Smart] Task [%s] for group [%s] started, interval: %s", taskName, s.Name(), interval.Round(time.Second).String())

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if tunnel.Status() == tunnel.Running {
					task()
				}
			case <-s.ctx.Done():
				return
			}
		}
	}()
}

func (s *Smart) cleanupOrphanedNodeCache() {
	proxies := s.GetProxies(true)
	proxyMap := make(map[string]bool, len(proxies))
	for _, proxy := range proxies {
		proxyMap[proxy.Name()] = true
	}

	// Remove proxies from route table that are no longer in the provider
	snapshot := s.routeTable.Snapshot(s.Name())
	seen := make(map[string]bool)
	for _, row := range snapshot.Rows {
		for _, dom := range row.Domains {
			for proxyName := range dom.Proxies {
				if seen[proxyName] {
					continue
				}
				seen[proxyName] = true
				if !proxyMap[proxyName] {
					s.routeTable.RemoveProxy(proxyName)
					log.Debugln("[Smart] Removed orphaned proxy [%s] from route table", proxyName)
				}
			}
		}
	}
}

// persistRouteTable atomically snapshots dirty cells and dirty row routing
// state, then enqueues them to the global bbolt batch queue.  Each snapshot
// (cells and rows) is a single lock window and clears its own dirty flags, so
// no dirty flag is lost to concurrent mutations.
func (s *Smart) persistRouteTable() {
	dirty := s.routeTable.SnapshotAndClearDirty()
	dirtyRows := s.routeTable.SnapshotAndClearDirtyRows()
	tableMeta, tableDirty := s.routeTable.SnapshotAndClearTableMeta()
	if len(dirty) == 0 && len(dirtyRows) == 0 && !tableDirty {
		return
	}

	store := cachefile.GetSmartStore()

	// Check whether the underlying DB is available.  If not, re-mark the
	// cells and rows dirty so the next cycle retries — otherwise we'd silently
	// discard data when the bbolt file can't be opened.
	if !store.IsDBAvailable() {
		for cellKey := range dirty {
			if parts := strings.SplitN(cellKey, "\x00", 3); len(parts) == 3 {
				s.routeTable.MarkDirty(parts[0], parts[1], parts[2])
			}
		}
		for routeKey := range dirtyRows {
			s.routeTable.MarkRowDirty(routeKey)
		}
		// Rebuilding a row after an unavailable persistence attempt marks the
		// table catalog dirty again on the next mutation. Preserve it explicitly
		// here so a pure eviction is also retried.
		if tableDirty {
			s.routeTable.MarkTableDirty()
		}
		log.Infoln("[Smart] DB unavailable, re-marked %d dirty route cells and %d rows for group [%s]", len(dirty), len(dirtyRows), s.Name())
		return
	}

	// Bound serialization and queue-merge memory. A large dirty route table
	// previously materialized every JSON payload plus multiple full operation
	// copies at once; fixed-size batches keep persistence peak memory stable.
	ops := make([]smart.StoreOperation, 0, smartPersistBatchSize)
	flushBatch := func() {
		if len(ops) == 0 {
			return
		}
		store.AppendToGlobalQueue(ops...)
		ops = make([]smart.StoreOperation, 0, smartPersistBatchSize)
	}
	appendOp := func(op smart.StoreOperation) {
		ops = append(ops, op)
		if len(ops) >= smartPersistBatchSize {
			flushBatch()
		}
	}

	for cellKey, pc := range dirty {
		// cellKey format: {routeKey}\x00{domain}\x00{proxyName}
		parts := strings.SplitN(cellKey, "\x00", 3)
		if len(parts) != 3 {
			continue
		}
		key, domain, proxy := parts[0], parts[1], parts[2]

		data, err := json.Marshal(pc)
		if err != nil {
			continue
		}

		appendOp(smart.StoreOperation{
			Type:   smart.OpSaveRoute,
			Group:  s.Name(),
			Config: s.configName,
			Target: key + "/" + domain + "/" + proxy,
			Data:   data,
		})
	}

	for routeKey, pr := range dirtyRows {
		data, err := json.Marshal(pr)
		if err != nil {
			continue
		}
		appendOp(smart.StoreOperation{
			Type:   smart.OpSaveRouteMeta,
			Group:  s.Name(),
			Config: s.configName,
			Target: routeKey,
			Data:   data,
		})
	}

	if tableDirty {
		if data, err := json.Marshal(tableMeta); err == nil {
			appendOp(smart.StoreOperation{
				Type:   smart.OpSaveRouteMeta,
				Group:  s.Name(),
				Config: s.configName,
				Target: smart.RouteTableMetaKey,
				Data:   data,
			})
		}
	}
	flushBatch()

	log.Infoln("[Smart] Enqueued %d dirty route cells and %d rows for group [%s]", len(dirty), len(dirtyRows), s.Name())
}

// decayFailedCounts reduces every route cell's FailedCount by 0.1 (floor 0).
func (s *Smart) decayFailedCounts() {
	count := s.routeTable.DecayFailedCounts()
	if count > 0 {
		log.Debugln("[Smart] Decayed FailedCount for %d cells in group [%s]", count, s.Name())
	}
}

// ── Status test ─────────────────────────────────────────────

func (s *Smart) StatusTest(proxy C.Proxy, host string) (uint16, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), C.DefaultTCPTimeout)
	defer cancel()
	url := "https://" + host + "/?z=" + strconv.FormatInt(randInt63(), 10)
	return proxy.StatusTest(ctx, url)
}

func randInt63() int64 {
	// Simple fast random for URL cache-busting
	return time.Now().UnixNano()
}

// sampleConnection selects passive telemetry once per connection. Zero retains
// the historical default (full sampling); routing and failures are never sampled.
func (s *Smart) sampleConnection() bool {
	return s.sampleRate <= 0 || s.sampleRate >= 1 || rand.Float64() < s.sampleRate
}
