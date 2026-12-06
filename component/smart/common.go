package smart

import (
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/log"
)

const (
	OpSaveNodeState = iota
	OpSaveStats
	OpSavePrefetch
	OpSaveRanking
	OpSaveHostFailures
	OpSaveRoute
	OpSaveRouteMeta
)

const (
	KeyTypePrefetch     = "prefetch"
	KeyTypeNode         = "node"
	KeyTypeStats        = "stats"
	KeyTypeRanking      = "ranking"
	KeyTypeHostFailures = "failures"
	KeyTypeRoute        = "route"
	KeyTypeRouteMeta    = "route_meta"
)

const (
	MinTargetsLimit     = 500
	MinBatchThreshLimit = 50

	HostFailureNodeTTL = 24 * time.Hour

	RankMostUsed   = "MostUsed"
	RankOccasional = "OccasionalUsed"
	RankRarelyUsed = "RarelyUsed"
)

var (
	db               *bbolt.DB
	bucketSmartStats = []byte("smart_stats")

	globalOperationQueue atomic.TypedValue[[]StoreOperation]
	operationQueueMutex  sync.Mutex
	flushMutex           sync.Mutex

	globalCacheParams struct {
		BatchSaveThreshold int
		MaxTargets         int
		mutex              sync.RWMutex
	}
)

type (
	Store struct {
		// Keep node updates visible while a drained batch is still being written.
		nodeStates sync.Map
	}

	StoreOperation struct {
		Type   int
		Group  string
		Config string
		Target string
		Node   string
		Data   []byte
	}
)

func NewStore(newdb *bbolt.DB) *Store {
	db = newdb
	InitCache()
	InitQueue()
	return &Store{}
}

// 格式化数据库键
func FormatDBKey(parts ...string) string {
	size := 5
	for _, part := range parts {
		if part != "" {
			size += 1 + len(part)
		}
	}
	var b strings.Builder
	b.Grow(size)
	b.WriteString("smart")
	for _, part := range parts {
		if part != "" {
			b.WriteByte('/')
			b.WriteString(part)
		}
	}
	return b.String()
}

func formatOperationKey(op *StoreOperation) string {
	switch op.Type {
	case OpSaveNodeState:
		return FormatDBKey(KeyTypeNode, op.Config, op.Group, op.Node)
	case OpSaveStats:
		return FormatDBKey(KeyTypeStats, op.Config, op.Group, op.Target, op.Node)
	case OpSavePrefetch:
		return FormatDBKey(KeyTypePrefetch, op.Config, op.Group, op.Target)
	case OpSaveRanking:
		return FormatDBKey(KeyTypeRanking, op.Config, op.Group)
	case OpSaveHostFailures:
		return FormatDBKey(KeyTypeHostFailures, op.Config, op.Group, op.Target)
	case OpSaveRoute:
		return FormatDBKey(KeyTypeRoute, op.Config, op.Group, op.Target)
	case OpSaveRouteMeta:
		return FormatDBKey(KeyTypeRouteMeta, op.Config, op.Group, op.Target)
	default:
		return ""
	}
}

// 获取批量保存阈值
func GetBatchSaveThreshold() int {
	globalCacheParams.mutex.RLock()
	defer globalCacheParams.mutex.RUnlock()

	if globalCacheParams.BatchSaveThreshold <= 0 {
		return MinBatchThreshLimit
	}

	return globalCacheParams.BatchSaveThreshold
}

func InitQueue() {
	threshold := GetBatchSaveThreshold()
	emptyQueue := make([]StoreOperation, 0, threshold)
	replaceGlobalQueue(emptyQueue)
}

// mergeOperations flattens the given operation slices into one, deduplicating
// by formatOperationKey with later slices overriding earlier ones.
func mergeOperations(slices ...[]StoreOperation) []StoreOperation {
	opMap := make(map[string]StoreOperation)
	for _, ops := range slices {
		for i := range ops {
			if key := formatOperationKey(&ops[i]); key != "" {
				opMap[key] = ops[i]
			}
		}
	}
	out := make([]StoreOperation, 0, len(opMap))
	for _, op := range opMap {
		out = append(out, op)
	}
	return out
}

func (s *Store) AppendToGlobalQueue(operations ...StoreOperation) {
	if len(operations) == 0 {
		return
	}

	shouldFlush := false
	var snapshot []StoreOperation

	updateGlobalQueue(func(old []StoreOperation) []StoreOperation {
		newQueue := mergeOperations(old, operations)

		threshold := GetBatchSaveThreshold()
		if len(newQueue) >= threshold {
			shouldFlush = true
			snapshot = make([]StoreOperation, len(newQueue))
			copy(snapshot, newQueue)
			return make([]StoreOperation, 0, threshold)
		}

		return newQueue
	})

	if shouldFlush && len(snapshot) > 0 {
		// Synchronous flush under global mutex so that:
		// 1. Two concurrent threshold-triggered flushes cannot interleave.
		// 2. No old snapshot can land in the DB after a newer one.
		// 3. On failure the snapshot is re-enqueued for the next persist
		//    cycle or the final FlushQueue(true) on Close.
		flushMutex.Lock()
		if err := s.BatchSave(snapshot); err != nil {
			log.Warnln("[Smart] Sync batch save failed, re-enqueuing %d operations: %v", len(snapshot), err)
			// Merge old snapshot first, then current queue, so that newer
			// values in the current queue override older snapshot values.
			updateGlobalQueue(func(old []StoreOperation) []StoreOperation {
				return mergeOperations(snapshot, old)
			})
		} else {
			log.Debugln("[Smart] Queue datas saved, operations: [%d]", len(snapshot))
		}
		flushMutex.Unlock()
	}
}

func replaceGlobalQueue(newQueue []StoreOperation) {
	operationQueueMutex.Lock()
	defer operationQueueMutex.Unlock()
	globalOperationQueue.Store(newQueue)
}

func getGlobalQueueSnapshot() []StoreOperation {
	current := globalOperationQueue.Load()
	snapshot := make([]StoreOperation, len(current))
	copy(snapshot, current)
	return snapshot
}

// Queue updates are serialized locally; published slices remain immutable so
// readers can continue using Alpha's atomic Load without holding the queue lock.
func updateGlobalQueue(updateFunc func([]StoreOperation) []StoreOperation) {
	operationQueueMutex.Lock()
	defer operationQueueMutex.Unlock()
	globalOperationQueue.Store(updateFunc(globalOperationQueue.Load()))
}

func drainGlobalQueue(force bool) []StoreOperation {
	threshold := GetBatchSaveThreshold()
	var snapshot []StoreOperation

	updateGlobalQueue(func(current []StoreOperation) []StoreOperation {
		if len(current) == 0 {
			return current
		}
		if !force && len(current) < threshold {
			return current
		}

		snapshot = make([]StoreOperation, len(current))
		copy(snapshot, current)
		return make([]StoreOperation, 0, threshold)
	})

	return snapshot
}

func removeFromGlobalQueue(shouldRemove func(StoreOperation) bool) {
	updateGlobalQueue(func(currentQueue []StoreOperation) []StoreOperation {
		newQueue := make([]StoreOperation, 0, len(currentQueue))
		for _, op := range currentQueue {
			if !shouldRemove(op) {
				newQueue = append(newQueue, op)
			}
		}
		return newQueue
	})
}

func filterQueueByConfig(config string) {
	removeFromGlobalQueue(func(op StoreOperation) bool { return op.Config == config })
}

func filterQueueByGroup(group, config string) {
	removeFromGlobalQueue(func(op StoreOperation) bool { return op.Group == group && op.Config == config })
}

// 按级别刷新缓存
func (s *Store) FlushByLevel(level string, config string, group string) error {
	if level == "" {
		return errors.New("flush level cannot be empty")
	}

	if level == "all" {
		InitQueue()
	} else if level == "config" {
		filterQueueByConfig(config)
	} else if level == "group" {
		filterQueueByGroup(group, config)
	}

	s.clearCache(level, config, group)
	s.clearNodeStates(level, config, group)

	if level == "all" {
		s.DBBatchDeletePrefix([]string{"smart"}, false)
	} else if level == "config" {
		s.DBBatchDeletePrefix([]string{
			FormatDBKey(KeyTypeStats, config),
			FormatDBKey(KeyTypeNode, config),
			FormatDBKey(KeyTypeRanking, config),
			FormatDBKey(KeyTypePrefetch, config),
			FormatDBKey(KeyTypeHostFailures, config),
			FormatDBKey(KeyTypeRoute, config),
			FormatDBKey(KeyTypeRouteMeta, config),
		}, false)
	} else if level == "group" {
		s.DBBatchDeletePrefix([]string{
			FormatDBKey(KeyTypeStats, config, group),
			FormatDBKey(KeyTypeNode, config, group),
			FormatDBKey(KeyTypeRanking, config, group),
			FormatDBKey(KeyTypePrefetch, config, group),
			FormatDBKey(KeyTypeHostFailures, config, group),
			FormatDBKey(KeyTypeRoute, config, group),
			FormatDBKey(KeyTypeRouteMeta, config, group),
		}, false)
	}

	return nil
}

// 清空所有缓存
func (s *Store) FlushAll() error {
	log.Debugln("[Smart] Starting FlushAll, current queue length: %d", len(globalOperationQueue.Load()))
	err := s.FlushByLevel("all", "", "")
	if err == nil {
		log.Debugln("[Smart] All Smart data cleared")
	}
	return err
}

// 按配置清空缓存
func (s *Store) FlushByConfig(config string) error {
	err := s.FlushByLevel("config", config, "")
	if err == nil {
		log.Debugln("[Smart] All data for config [%s] cleared", config)
	}
	return err
}

// Alpha host status cache and recovery parameters.
const (
	hostStatusRetryAfter     = 4 * time.Hour
	hostStatusViewTTLSeconds = 30
	hostStrikeWindow         = 5 * time.Minute
	hostStrikeLimit          = 2
)
