package smart

import (
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	C "github.com/metacubex/mihomo/constant"
)

type NodeState struct {
	Name           string `json:"name"`
	LastChecked    int64  `json:"last_checked"`
	BlockedUntil   int64  `json:"blocked_until"`
	ThresholdGrade int    `json:"threshold_grade,omitempty"`
	ExitRegion     string `json:"exit_region,omitempty"`
	ExitKey        string `json:"exit_key,omitempty"`
	ExitUpdated    int64  `json:"exit_updated,omitempty"`
	ExitFailed     int64  `json:"exit_failed,omitempty"`
}

type CodeNodeSet struct {
	Nodes        map[string]int64  `json:"nodes"`
	FailCounts   map[string]int    `json:"fail_counts,omitempty"`
	NodeHosts    map[string]string `json:"node_hosts,omitempty"`
	BackoffUntil map[string]int64  `json:"backoff_until,omitempty"`
}

type HostStatus struct {
	initOnce    sync.Once            `json:"-"`
	mu          sync.RWMutex         `json:"-"`
	LastFailure int64                `json:"last_failure,omitempty"`
	LastCheck   int64                `json:"last_check,omitempty"`
	Blocked     bool                 `json:"blocked,omitempty"`
	Codes       map[int]*CodeNodeSet `json:"codes,omitempty"`

	rev  atomic.Int64                      `json:"-"`
	view atomic.TypedValue[hostStatusView] `json:"-"`
}

type hostStatusView struct {
	rev     int64
	limit   int
	expire  int64
	nodes   map[string]int
	blocked bool
}

type NodeRankItem struct {
	Name   string
	Rank   string
	Weight float64
}

type NodeRank struct {
	LastUpdated int64          `json:"last_updated"`
	Result      []NodeRankItem `json:"result"`
}

// Beta-local exclusion codes. Each one is a fixed-TTL exclusion owned by a
// single Beta sensor; none takes part in Alpha's code precedence, and none
// updates the host's LastFailure that drives code-2 backoff.
const (
	HostStatusStalled            = 7
	HostStatusHighRetransmission = 8
	// HostStatusDoubt excludes a node whose measured performance on this host
	// fell far behind its peers. It never escalates, and neither a reachability
	// answer nor the robots.txt recovery probe clears it: those observe
	// reachability, not the performance that triggered the doubt.
	HostStatusDoubt = 9
)

func localExclusion(code int) bool {
	return code == HostStatusStalled || code == HostStatusHighRetransmission || code == HostStatusDoubt
}

func escalatingHostTTL(count int, initial time.Duration) time.Duration {
	switch count {
	case 1:
		return initial
	case 2:
		return 15 * time.Minute
	case 3:
		return time.Hour
	case 4:
		return 4 * time.Hour
	default:
		return HostFailureNodeTTL
	}
}

// Host access state ported from Alpha; kept separate from Beta route quality.
func countsTowardBlock(code int) bool {
	return code != 1 && code != 2 && !localExclusion(code)
}

func buildHostStatusView(codes map[int]*CodeNodeSet, now int64, hostFailLimit int) (map[string]int, bool) {
	var nodes map[string]int
	blockingCount := 0

	for code, codeSet := range codes {
		if codeSet == nil {
			continue
		}
		for nodeName, nodeEntry := range codeSet.Nodes {
			if nodeEntry == 0 || nodeEntry > now {
				if nodes == nil {
					nodes = make(map[string]int)
				}
				if oldCode, exists := nodes[nodeName]; !exists || code < oldCode {
					nodes[nodeName] = code
				}
			}
			if countsTowardBlock(code) && nodeEntry > now {
				blockingCount++
			}
		}
	}

	return nodes, blockingCount > hostFailLimit
}

func (s *Store) GetHostStatus(group, config, wildcardTarget string, hostFailLimit int, extraTargets ...string) (failNodes map[string]int, blocked bool) {
	now := time.Now().Unix()

	lookup := func(pathPrefix string) (nodes map[string]int, blocked bool) {
		hs, _ := hostStatusCache.GetOrStore(pathPrefix, func() *HostStatus { return &HostStatus{} })
		hs.initOnce.Do(func() {
			if rawResult, err := s.GetSubBytesByPath(pathPrefix); err == nil {
				for _, data := range rawResult {
					if json.Unmarshal(data, hs) == nil {
						break
					}
				}
			}
			hs.rev.Add(1)
		})

		hs.mu.RLock()
		rev := hs.rev.Load()
		if cached := hs.view.Load(); cached.rev == rev && cached.limit == hostFailLimit && now < cached.expire {
			nodes, blocked = cached.nodes, cached.blocked
			hs.mu.RUnlock()
			return nodes, blocked
		}
		nodes, blocked = buildHostStatusView(hs.Codes, now, hostFailLimit)

		expire := now + hostStatusViewTTLSeconds
		for _, cs := range hs.Codes {
			if cs != nil {
				for _, until := range cs.Nodes {
					if until > now && until < expire {
						expire = until
					}
				}
			}
		}
		hs.mu.RUnlock()
		hs.view.Store(hostStatusView{
			rev:     rev,
			limit:   hostFailLimit,
			expire:  expire,
			nodes:   nodes,
			blocked: blocked,
		})

		return nodes, blocked
	}

	failNodes, blocked = lookup(FormatDBKey(KeyTypeHostFailures, config, group, wildcardTarget))

	for _, extraTarget := range extraTargets {
		if extraTarget == "" || extraTarget == wildcardTarget {
			continue
		}
		if extraNodes, _ := lookup(FormatDBKey(KeyTypeHostFailures, config, group, extraTarget)); len(extraNodes) > 0 {
			if len(failNodes) == 0 {
				// the view is shared with the cache and is never written by a caller
				failNodes = extraNodes
				continue
			}
			merged := make(map[string]int, len(failNodes)+len(extraNodes))
			for k, v := range failNodes {
				merged[k] = v
			}
			for k, v := range extraNodes {
				if oldCode, exists := merged[k]; !exists || v < oldCode {
					merged[k] = v
				}
			}
			failNodes = merged
		}
	}

	return
}

// EarliestHostCandidate finds and optionally reopens one temporary exclusion only when all
// eligible candidates are excluded. Selection and clearing share the host lock,
// so concurrent callers cannot reopen different nodes from the same snapshot.
// Zero expiry means permanent exclusion; it must never be used to restore use.
func (s *Store) EarliestHostCandidate(group, config, target string, names []string, hostFailLimit int, restore bool) string {
	if len(names) == 0 {
		return ""
	}
	// Initialise the same authoritative record used by readers and probe updates.
	s.GetHostStatus(group, config, target, hostFailLimit)
	path := FormatDBKey(KeyTypeHostFailures, config, group, target)
	hs, ok := hostStatusCache.Get(path)
	if !ok {
		return ""
	}
	hs.mu.Lock()
	defer hs.mu.Unlock()
	now := time.Now().Unix()
	nodes, blocked := buildHostStatusView(hs.Codes, now, hostFailLimit)
	chosen := ""
	var earliest int64
	for _, name := range names {
		code := nodes[name]
		if code == 0 || (blocked && code != 1) {
			return "" // Another caller already restored a usable candidate.
		}
		var until int64
		permanent := false
		for _, cs := range hs.Codes {
			if cs == nil {
				continue
			}
			if expiry, exists := cs.Nodes[name]; exists {
				if expiry == 0 {
					permanent = true
				} else if expiry > until {
					until = expiry
				}
			}
		}
		if !permanent && until > now && (chosen == "" || until < earliest || until == earliest && name < chosen) {
			chosen, earliest = name, until
		}
	}
	if chosen == "" || !restore {
		return chosen
	}
	for _, cs := range hs.Codes {
		if cs != nil {
			delete(cs.Nodes, chosen)
			delete(cs.NodeHosts, chosen)
			// Keep FailCounts and LastFailure: this is a trial, not proof of recovery.
		}
	}
	hs.rev.Add(1)
	data, err := json.Marshal(hs)
	if err == nil {
		s.AppendToGlobalQueue(StoreOperation{Type: OpSaveHostFailures, Group: group, Config: config, Target: target, Data: data})
	}
	return chosen
}

func (s *Store) UpdateHostStatus(group, config, wildcardTarget string, metadata *C.Metadata, name string, maxFailedTimes int, hostFailLimit int, failure, checked bool, statusCode int64, ttl time.Duration) bool {
	if !checked {
		return false
	}

	newCode := int(statusCode)

	var host string
	if failure && newCode == 2 {
		if metadata.RoutingHost() == "" {
			return false
		}
		host = ResponseTarget(metadata).Record()
	}

	blockTTL := HostFailureNodeTTL
	if ttl > 0 {
		blockTTL = ttl
	}

	pathPrefix := FormatDBKey(KeyTypeHostFailures, config, group, wildcardTarget)

	var failedBlock bool
	now := time.Now().Unix()

	hs, _ := hostStatusCache.GetOrStore(pathPrefix, func() *HostStatus { return &HostStatus{} })

	hs.initOnce.Do(func() {
		rawResult, err := s.GetSubBytesByPath(pathPrefix)
		if err == nil {
			for _, data := range rawResult {
				if err := json.Unmarshal(data, hs); err == nil {
					break
				}
			}
		}
	})

	hs.mu.Lock()
	defer hs.mu.Unlock()
	hs.rev.Add(1)

	if hs.Codes == nil {
		hs.Codes = make(map[int]*CodeNodeSet)
	}

	for code, codeSet := range hs.Codes {
		if codeSet == nil {
			delete(hs.Codes, code)
			continue
		}
		if code == 1 {
			continue
		}
		if code == HostStatusHighRetransmission {
			for nodeName := range codeSet.FailCounts {
				expiry := codeSet.BackoffUntil[nodeName]
				if expiry == 0 {
					expiry = codeSet.Nodes[nodeName]
				}
				if now-expiry > int64(hostStatusRetryAfter.Seconds()) {
					delete(codeSet.Nodes, nodeName)
					delete(codeSet.FailCounts, nodeName)
					delete(codeSet.BackoffUntil, nodeName)
				}
			}
			if len(codeSet.FailCounts) == 0 {
				delete(hs.Codes, code)
			}
			continue
		}
		if code == 2 {
			for nodeName, nodeEntry := range codeSet.Nodes {
				if nodeEntry != 0 && nodeEntry <= now {
					delete(codeSet.Nodes, nodeName)
					if codeSet.NodeHosts != nil {
						delete(codeSet.NodeHosts, nodeName)
					}
				}
			}
			// FailCounts keep the back off alive, they are dropped once the host is quiet again
			if now-hs.LastFailure > int64(hostStatusRetryAfter.Seconds()) {
				codeSet.FailCounts = nil
			}
			if len(codeSet.Nodes) == 0 && len(codeSet.FailCounts) == 0 {
				delete(hs.Codes, code)
			}
			continue
		}
		for nodeName, nodeEntry := range codeSet.Nodes {
			if nodeEntry != 0 && nodeEntry <= now {
				delete(codeSet.Nodes, nodeName)
				if codeSet.FailCounts != nil {
					delete(codeSet.FailCounts, nodeName)
				}
			}
		}
		if len(codeSet.Nodes) == 0 && len(codeSet.FailCounts) == 0 {
			delete(hs.Codes, code)
		}
	}

	oldLastFailure := hs.LastFailure
	currentCode := -1

	for code, codeSet := range hs.Codes {
		if codeSet == nil || localExclusion(code) {
			continue
		}
		if _, ok := codeSet.Nodes[name]; ok {
			if currentCode == -1 || code < currentCode {
				currentCode = code
			}
		}
		if codeSet.FailCounts != nil {
			if _, ok := codeSet.FailCounts[name]; ok {
				// a pending strike must not shadow the other codes
				if code != 4 && code != 6 {
					if currentCode == -1 || code < currentCode {
						currentCode = code
					}
				}
			}
		}
	}

	if !failure && newCode == 0 {
		for code, codeSet := range hs.Codes {
			if code == 1 || code == HostStatusHighRetransmission || code == HostStatusDoubt || codeSet == nil {
				continue
			}
			delete(codeSet.Nodes, name)
			if codeSet.FailCounts != nil {
				delete(codeSet.FailCounts, name)
			}
			if codeSet.NodeHosts != nil {
				delete(codeSet.NodeHosts, name)
			}
		}
		goto saveAndReturn
	}

	// the first strike only counts, the second excludes the node
	if failure && (newCode == 4 || newCode == 6) {
		count := 1
		if oldLastFailure != 0 && now-oldLastFailure <= int64(hostStrikeWindow.Seconds()) {
			if codeSet := hs.Codes[newCode]; codeSet != nil && codeSet.FailCounts != nil {
				count = codeSet.FailCounts[name] + 1
			}
		}
		if count < hostStrikeLimit {
			if hs.Codes[newCode] == nil {
				hs.Codes[newCode] = &CodeNodeSet{Nodes: make(map[string]int64)}
			}
			codeSet := hs.Codes[newCode]
			if codeSet.FailCounts == nil {
				codeSet.FailCounts = make(map[string]int)
			}
			codeSet.FailCounts[name] = count
			hs.LastFailure = now
			goto saveAndReturn
		}
	}

	if currentCode != -1 && currentCode != newCode && !localExclusion(newCode) {
		if newCode > currentCode {
			goto saveAndReturn
		}
		for code, codeSet := range hs.Codes {
			if code == newCode || localExclusion(code) || codeSet == nil {
				continue
			}
			delete(codeSet.Nodes, name)
			if codeSet.FailCounts != nil {
				delete(codeSet.FailCounts, name)
			}
			if codeSet.NodeHosts != nil {
				delete(codeSet.NodeHosts, name)
			}
		}
	}

	if failure || newCode == 3 {
		if !localExclusion(newCode) {
			hs.LastFailure = now
		}

		if hs.Codes[newCode] == nil {
			hs.Codes[newCode] = &CodeNodeSet{
				Nodes: make(map[string]int64),
			}
		}
		codeSet := hs.Codes[newCode]
		if codeSet.Nodes == nil {
			codeSet.Nodes = make(map[string]int64)
		}

		switch newCode {
		case 1:
			codeSet.Nodes[name] = 0 // TTL=0 means permanent
		case 2:
			if ttl > 0 {
				if codeSet.FailCounts == nil {
					codeSet.FailCounts = make(map[string]int)
				}
				count := codeSet.FailCounts[name] + 1
				if oldLastFailure != 0 && now-oldLastFailure > int64(hostStatusRetryAfter.Seconds()) {
					count = 1
				}
				codeSet.FailCounts[name] = count
				// a host that keeps rejecting must back off, a short exclusion would break
				// the per-target node consistency
				blockTTL = escalatingHostTTL(count, blockTTL)
			}
			codeSet.Nodes[name] = time.Now().Add(blockTTL).Unix()
			if codeSet.NodeHosts == nil {
				codeSet.NodeHosts = make(map[string]string)
			}
			codeSet.NodeHosts[name] = host
		case 3:
			if codeSet.FailCounts == nil {
				codeSet.FailCounts = make(map[string]int)
			}
			count := codeSet.FailCounts[name]
			if oldLastFailure == 0 || now-oldLastFailure > 300 {
				count = 1
			} else {
				count++
			}
			if count >= maxFailedTimes {
				codeSet.Nodes[name] = time.Now().Add(HostFailureNodeTTL).Unix()
				delete(codeSet.FailCounts, name)
				failedBlock = true
			} else {
				codeSet.FailCounts[name] = count
			}
		case HostStatusHighRetransmission:
			if codeSet.Nodes[name] > now {
				break
			}
			if codeSet.FailCounts == nil {
				codeSet.FailCounts = make(map[string]int)
			}
			codeSet.FailCounts[name]++
			// Confirmed retransmission starts at the 15-minute tier.
			blockTTL = escalatingHostTTL(codeSet.FailCounts[name]+1, blockTTL)
			if codeSet.BackoffUntil == nil {
				codeSet.BackoffUntil = make(map[string]int64)
			}
			codeSet.Nodes[name] = now + int64(blockTTL.Seconds())
			codeSet.BackoffUntil[name] = codeSet.Nodes[name]
			failedBlock = true

		case 4, 6:
			// the repeated strike is confirmed
			if codeSet.FailCounts != nil {
				delete(codeSet.FailCounts, name)
			}
			codeSet.Nodes[name] = time.Now().Add(blockTTL).Unix()
			failedBlock = true
		default:
			codeSet.Nodes[name] = time.Now().Add(blockTTL).Unix()
		}
	}

saveAndReturn:
	hs.LastCheck = now
	hostBlockingCount := 0

	for code, cs := range hs.Codes {
		if countsTowardBlock(code) && cs != nil {
			hostBlockingCount += len(cs.Nodes)
		}
	}
	if hostBlockingCount > hostFailLimit {
		hs.Blocked = true
		failedBlock = false
	} else {
		hs.Blocked = false
	}

	for code, codeSet := range hs.Codes {
		if codeSet == nil || (len(codeSet.Nodes) == 0 && len(codeSet.FailCounts) == 0) {
			delete(hs.Codes, code)
		}
	}

	// Beta's store has no queued delete operation; an empty record also clears
	// persisted failures and preserves its existing queue ordering semantics.
	data, err := json.Marshal(hs)
	if err != nil {
		return failedBlock
	}
	s.AppendToGlobalQueue(StoreOperation{
		Type: OpSaveHostFailures, Group: group, Config: config,
		Target: wildcardTarget, Data: data,
	})

	return failedBlock
}

func (s *Store) CheckHostStatus(group, config string, hostFailLimit int) (map[string]map[string]string, error) {
	pathPrefix := FormatDBKey(KeyTypeHostFailures, config, group)
	dataMap, err := s.GetSubBytesByPath(pathPrefix)
	if err != nil {
		return nil, err
	}

	// result[wildcardTarget][nodeName] = host
	result := make(map[string]map[string]string)
	now := time.Now().Unix()

	for fullPath, data := range dataMap {
		var hs HostStatus
		if err := json.Unmarshal(data, &hs); err != nil {
			continue
		}

		lastSlash := strings.LastIndexByte(fullPath, '/')
		if lastSlash < 0 {
			continue
		}
		wildcardTarget := fullPath[lastSlash+1:]

		cachePath := FormatDBKey(KeyTypeHostFailures, config, group, wildcardTarget)
		cacheHS, _ := hostStatusCache.GetOrStore(cachePath, func() *HostStatus { return &HostStatus{} })
		cacheHS.initOnce.Do(func() {
			if rawResult, err := s.GetSubBytesByPath(cachePath); err == nil {
				for _, data := range rawResult {
					if json.Unmarshal(data, cacheHS) == nil {
						break
					}
				}
			}
		})

		cacheHS.mu.Lock()
		hostBlockingCount := 0
		for code, cs := range cacheHS.Codes {
			if countsTowardBlock(code) && cs != nil {
				for _, nodeEntry := range cs.Nodes {
					if nodeEntry == 0 || nodeEntry > now {
						hostBlockingCount++
					}
				}
			}
		}
		dirty := false
		if cs := cacheHS.Codes[2]; cs != nil {
			maxEntry := now + int64(probeMaxBlockTTL/time.Second)
			for nodeName, nodeEntry := range cs.Nodes {
				if nodeEntry > maxEntry && cs.FailCounts[nodeName] == 0 {
					delete(cs.Nodes, nodeName)
					delete(cs.NodeHosts, nodeName)
					dirty = true
				}
			}
			if len(cs.Nodes) == 0 {
				delete(cacheHS.Codes, 2)
			}
		}
		if newBlocked := hostBlockingCount > hostFailLimit; newBlocked != cacheHS.Blocked {
			cacheHS.Blocked = newBlocked
			dirty = true
		}
		if dirty {
			cacheHS.rev.Add(1)
			if newData, merr := json.Marshal(cacheHS); merr == nil {
				s.AppendToGlobalQueue(StoreOperation{
					Type:   OpSaveHostFailures,
					Group:  group,
					Config: config,
					Target: wildcardTarget,
					Data:   newData,
				})
			}
		}
		codeSet, ok := cacheHS.Codes[2]
		if !ok || codeSet == nil || codeSet.NodeHosts == nil {
			cacheHS.mu.Unlock()
			continue
		}

		for nodeName, nodeEntry := range codeSet.Nodes {
			if nodeEntry == 0 || nodeEntry-now > int64((HostFailureNodeTTL-hostStatusRetryAfter).Seconds()) {
				continue
			}
			h, ok2 := codeSet.NodeHosts[nodeName]
			if !ok2 || h == "" {
				continue
			}
			if _, ok := result[wildcardTarget]; !ok {
				result[wildcardTarget] = make(map[string]string)
			}
			result[wildcardTarget][nodeName] = h
		}
		cacheHS.mu.Unlock()
	}

	return result, nil
}
