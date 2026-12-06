package smart

import (
	"github.com/metacubex/mihomo/common/lru"
)

var (
	dbResultCache *lru.LruCache[string, map[string][]byte]

	hostStatusCache *lru.LruCache[string, *HostStatus]
)

func InitCache() {
	globalCacheParams.mutex.Lock()
	defer globalCacheParams.mutex.Unlock()

	if hostStatusCache != nil {
		return
	}

	globalCacheParams.BatchSaveThreshold = MinBatchThreshLimit
	globalCacheParams.MaxTargets = MinTargetsLimit

	dbResultCache = lru.New[string, map[string][]byte](
		lru.WithSize[string, map[string][]byte](globalCacheParams.MaxTargets/4),
		lru.WithAge[string, map[string][]byte](300),
	)

	hostStatusCache = lru.New[string, *HostStatus](
		lru.WithSize[string, *HostStatus](globalCacheParams.MaxTargets/4),
		lru.WithAge[string, *HostStatus](300),
	)
}

// 按级别清理内存缓存
func (s *Store) clearCache(level string, config string, group string) {
	s.FlushQueue(true)

	if level == "all" {
		dbResultCache.Clear()
		hostStatusCache.Clear()
		return
	}

	if level == "config" {
		for _, kt := range []string{KeyTypeStats, KeyTypeNode, KeyTypePrefetch, KeyTypeRanking, KeyTypeHostFailures, KeyTypeRoute, KeyTypeRouteMeta} {
			dbResultCache.RemoveByKeyPrefix(FormatDBKey(kt, config) + "/")
		}
		hostStatusCache.RemoveByKeyPrefix(FormatDBKey(KeyTypeHostFailures, config) + "/")
	} else if level == "group" {
		for _, kt := range []string{KeyTypeStats, KeyTypeNode, KeyTypePrefetch, KeyTypeRanking, KeyTypeHostFailures, KeyTypeRoute, KeyTypeRouteMeta} {
			dbResultCache.Delete(FormatDBKey(kt, config, group))
		}
		hostStatusCache.RemoveByKeyPrefix(FormatDBKey(KeyTypeHostFailures, config, group) + "/")
	}
}
