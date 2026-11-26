package smart

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/rand"
	"sort"
	"strings"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/mihomo/log"
)

// BatchSave 批量保存操作
func (s *Store) BatchSave(operations []StoreOperation) error {
	if len(operations) == 0 {
		return nil
	}
	if db == nil {
		return errors.New("DB Cache file load failed")
	}

	type writeEntry struct {
		key  string
		data []byte
	}

	writeIndex := make(map[string]int, len(operations))
	entries := make([]writeEntry, 0, len(operations))
	for i := range operations {
		key := formatOperationKey(&operations[i])
		if key == "" {
			continue
		}
		if idx, ok := writeIndex[key]; ok {
			entries[idx].data = operations[i].Data
			continue
		}
		writeIndex[key] = len(entries)
		entries = append(entries, writeEntry{key: key, data: operations[i].Data})
	}
	if len(entries) == 0 {
		return nil
	}

	var err error
	err = db.Batch(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			var err error
			bucket, err = tx.CreateBucketIfNotExists(bucketSmartStats)
			if err != nil {
				return err
			}
		}

		for _, entry := range entries {
			if err := bucket.Put([]byte(entry.key), entry.data); err != nil {
				return err
			}
		}

		return nil
	})

	if err != nil {
		log.Debugln("[Smart] Batch save operation failed: %v", err)
	}

	return err
}

// FlushQueue drains the global operation queue and writes all pending
// operations to the database.  When force is false the queue is only
// drained when it meets the batch threshold.  Returns an error when
// the database write fails (the drained operations are re-enqueued).
func (s *Store) FlushQueue(force bool) error {
	ops := drainGlobalQueue(force)
	if len(ops) == 0 {
		return nil
	}

	// Serialize with threshold-triggered flushes from AppendToGlobalQueue
	// so that a late-arriving old snapshot cannot overwrite newer data.
	flushMutex.Lock()
	defer flushMutex.Unlock()

	if err := s.BatchSave(ops); err != nil {
		log.Warnln("[Smart] FlushQueue failed, re-enqueuing %d operations: %v", len(ops), err)
		// Re-enqueue: current queue values override the older snapshot.
		updateGlobalQueue(func(old []StoreOperation) []StoreOperation {
			return mergeOperations(ops, old)
		})
		return err
	}
	log.Debugln("[Smart] Queue datas saved, operations: [%d]", len(ops))
	return nil
}

func matchKeyPrefix(key, queryPrefix string, strict bool) bool {
	if !strings.HasPrefix(key, queryPrefix) {
		return false
	}
	if strict && len(key) > len(queryPrefix) && key[len(queryPrefix)] != '/' {
		return false
	}
	return true
}

func mergeIntoByPrefix(from, into map[string][]byte, queryPrefix string, strict bool) int {
	merged := 0
	for k, v := range from {
		if !matchKeyPrefix(k, queryPrefix, strict) {
			continue
		}
		if _, exists := into[k]; exists {
			continue
		}
		into[k] = v
		merged++
	}
	return merged
}

// 根据路径获取缓存数据
func (s *Store) GetSubBytesByPath(prefix string) (map[string][]byte, error) {
	result := make(map[string][]byte)

	globalCacheParams.mutex.RLock()
	configMaxTargets := globalCacheParams.MaxTargets / 2
	globalCacheParams.mutex.RUnlock()

	depth := strings.Count(prefix, "/") + 1
	if depth < 3 || !strings.HasPrefix(prefix, "smart/") {
		return result, nil
	}
	rest := prefix[6:] // skip "smart/"
	var keyType, config, group, seg4, seg5 string
	keyType, rest, _ = strings.Cut(rest, "/")
	config, rest, _ = strings.Cut(rest, "/")
	if depth >= 4 {
		group, rest, _ = strings.Cut(rest, "/")
	}
	if depth >= 5 {
		seg4, rest, _ = strings.Cut(rest, "/")
	}
	if depth >= 6 {
		seg5, _, _ = strings.Cut(rest, "/")
	}

	strict := false
	switch keyType {
	case KeyTypeNode, KeyTypePrefetch, KeyTypeHostFailures:
		if depth == 5 {
			strict = true
		}
	case KeyTypeRanking:
		if depth == 4 {
			strict = true
		}
	case KeyTypeStats:
		if depth == 6 {
			strict = true
		}
	}

	// 从队列获取结果
	ops := getGlobalQueueSnapshot()
	for _, op := range ops {
		if op.Config != config {
			continue
		}
		if depth >= 4 && op.Group != group {
			continue
		}

		switch keyType {
		case KeyTypeNode:
			if op.Type == OpSaveNodeState && op.Node != "" {
				if depth >= 5 && seg4 != op.Node {
					continue
				}
				result[FormatDBKey(KeyTypeNode, op.Config, op.Group, op.Node)] = op.Data
			}
		case KeyTypeStats:
			if op.Type == OpSaveStats && op.Target != "" && op.Node != "" {
				if depth >= 5 && seg4 != op.Target {
					continue
				}
				if depth >= 6 && seg5 != op.Node {
					continue
				}
				result[FormatDBKey(KeyTypeStats, op.Config, op.Group, op.Target, op.Node)] = op.Data
			}
		case KeyTypePrefetch:
			if op.Type == OpSavePrefetch && op.Target != "" {
				if depth >= 5 && seg4 != op.Target {
					continue
				}
				result[FormatDBKey(KeyTypePrefetch, op.Config, op.Group, op.Target)] = op.Data
			}
		case KeyTypeRanking:
			if op.Type == OpSaveRanking {
				result[FormatDBKey(KeyTypeRanking, op.Config, op.Group)] = op.Data
			}
		case KeyTypeHostFailures:
			if op.Type == OpSaveHostFailures && op.Target != "" {
				if depth >= 5 && seg4 != op.Target {
					continue
				}
				result[FormatDBKey(KeyTypeHostFailures, op.Config, op.Group, op.Target)] = op.Data
			}
		case KeyTypeRoute:
			if op.Type == OpSaveRoute && op.Target != "" {
				if depth >= 5 && seg4 != op.Target {
					continue
				}
				result[FormatDBKey(KeyTypeRoute, op.Config, op.Group, op.Target)] = op.Data
			}
		case KeyTypeRouteMeta:
			if op.Type == OpSaveRouteMeta && op.Target != "" {
				if depth >= 5 && seg4 != op.Target {
					continue
				}
				result[FormatDBKey(KeyTypeRouteMeta, op.Config, op.Group, op.Target)] = op.Data
			}
		}
	}

	if strict && len(result) > 0 {
		return result, nil
	}

	maxResults := -1
	if configMaxTargets > 1 {
		maxResults = configMaxTargets
	}

	hasGroupLevel := false
	var groupPrefix string

	switch keyType {
	case KeyTypeStats, KeyTypeNode, KeyTypePrefetch, KeyTypeHostFailures, KeyTypeRanking, KeyTypeRoute, KeyTypeRouteMeta:
		if depth >= 4 {
			hasGroupLevel = true
			groupPrefix = FormatDBKey(keyType, config, group)
		}
	}

	if hasGroupLevel && maxResults > 0 {
		if cachedGroup, ok := dbResultCache.Get(groupPrefix); ok {
			merged := mergeIntoByPrefix(cachedGroup, result, prefix, strict)
			if depth == 4 || merged > 0 {
				return result, nil
			}
			if strict {
				groupResult, err := s.DBViewPrefixScan(groupPrefix, maxResults, false)
				if err == nil {
					dbResultCache.Set(groupPrefix, groupResult)
					merged = mergeIntoByPrefix(groupResult, result, prefix, strict)
					if depth == 4 || merged > 0 {
						return result, nil
					}
				}
			}
		} else {
			groupResult, err := s.DBViewPrefixScan(groupPrefix, maxResults, false)
			if err == nil {
				dbResultCache.Set(groupPrefix, groupResult)
				merged := mergeIntoByPrefix(groupResult, result, prefix, strict)
				if depth == 4 || merged > 0 {
					return result, nil
				}
			}
		}
		return result, nil
	}

	if cached, ok := dbResultCache.Get(prefix); ok && maxResults > 0 {
		for k, v := range cached {
			if _, exists := result[k]; !exists {
				result[k] = v
			}
		}
	} else {
		dbResult, err := s.DBViewPrefixScan(prefix, maxResults, strict)
		if err != nil {
			return result, nil
		}
		if maxResults > 0 && !hasGroupLevel {
			if keyType != KeyTypeStats && keyType != KeyTypeHostFailures {
				dbResultCache.Set(prefix, dbResult)
			}
		}
		for k, v := range dbResult {
			if _, exists := result[k]; !exists {
				result[k] = v
			}
		}
	}

	return result, nil
}

// 从数据库获取单个条目
func (s *Store) DBViewGetItem(key string) ([]byte, error) {
	if db == nil {
		return nil, errors.New("DB Cache file load failed")
	}
	keyBytes := []byte(key)

	var data []byte
	err := db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			return errors.New("bucket not found")
		}

		value := bucket.Get(keyBytes)
		if value == nil {
			return errors.New("item not found")
		}

		data = append(data[:0], value...)
		return nil
	})
	return data, err
}

// 将单个条目保存到数据库
func (s *Store) DBBatchPutItem(key string, value []byte) error {
	if db == nil {
		return errors.New("DB Cache file load failed")
	}
	keyBytes := []byte(key)

	return db.Batch(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			var err error
			bucket, err = tx.CreateBucketIfNotExists(bucketSmartStats)
			if err != nil {
				return err
			}
		}
		return bucket.Put(keyBytes, value)
	})
}

// 扫描前缀匹配的记录并随机返回结果
func (s *Store) DBViewPrefixScan(prefix string, maxResults int, strict bool) (map[string][]byte, error) {
	if db == nil {
		return nil, errors.New("DB Cache file load failed")
	}

	resultCap := 0
	if maxResults > 0 {
		resultCap = maxResults
	}
	result := make(map[string][]byte, resultCap)

	if maxResults == 0 {
		return result, nil
	}

	type kv struct {
		key string
		val []byte
	}

	var reservoir []kv
	seen := 0

	err := db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			return nil
		}
		cursor := bucket.Cursor()
		prefixBytes := []byte(prefix)

		if maxResults < 0 {
			for k, v := cursor.Seek(prefixBytes); k != nil && bytes.HasPrefix(k, prefixBytes); k, v = cursor.Next() {
				if strict && len(k) > len(prefixBytes) && k[len(prefixBytes)] != '/' {
					continue
				}
				keyCopy := string(k)
				dataCopy := make([]byte, len(v))
				copy(dataCopy, v)
				result[keyCopy] = dataCopy
			}
			return nil
		}

		reservoir = make([]kv, 0, maxResults)
		for k, v := cursor.Seek(prefixBytes); k != nil && bytes.HasPrefix(k, prefixBytes); k, v = cursor.Next() {
			if strict && len(k) > len(prefixBytes) && k[len(prefixBytes)] != '/' {
				continue
			}

			if len(reservoir) < maxResults {
				dataCopy := make([]byte, len(v))
				copy(dataCopy, v)
				reservoir = append(reservoir, kv{key: string(k), val: dataCopy})
				seen++
				continue
			}

			seen++
			j := rand.Intn(seen)
			if j < maxResults {
				dataCopy := make([]byte, len(v))
				copy(dataCopy, v)
				reservoir[j] = kv{key: string(k), val: dataCopy}
			}
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	for _, item := range reservoir {
		result[item.key] = item.val
	}

	return result, nil
}

// 删除前缀匹配的所有记录
func (s *Store) DBBatchDeletePrefix(prefixes []string, strict bool) error {
	if db == nil {
		return errors.New("DB Cache file load failed")
	}

	return db.Batch(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			return nil
		}

		cursor := bucket.Cursor()
		for _, prefix := range prefixes {
			prefixBytes := []byte(prefix)
			for k, _ := cursor.Seek(prefixBytes); k != nil && bytes.HasPrefix(k, prefixBytes); {
				if strict && len(k) > len(prefixBytes) && k[len(prefixBytes)] != '/' {
					k, _ = cursor.Next()
					continue
				}
				if err := cursor.Delete(); err != nil {
					return err
				}
				k, _ = cursor.Next()
			}
		}
		return nil
	})
}

// scanRouteRecords is an exhaustive restoration read, independent of the
// random, capped query cache. Pending writes override stored records. Values
// are valid only during visit; the visitor must not write to the database.
func (s *Store) scanRouteRecords(kind, config, group string, visit func(string, []byte)) error {
	if db == nil {
		return errors.New("DB Cache file load failed")
	}
	prefix := FormatDBKey(kind, config, group) + "/"
	pending := make(map[string][]byte)
	for _, op := range getGlobalQueueSnapshot() {
		if op.Config == config && op.Group == group &&
			(kind == KeyTypeRoute && op.Type == OpSaveRoute || kind == KeyTypeRouteMeta && op.Type == OpSaveRouteMeta) {
			pending[FormatDBKey(kind, config, group, op.Target)] = op.Data
		}
	}
	err := db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			return nil
		}
		cursor := bucket.Cursor()
		for k, v := cursor.Seek([]byte(prefix)); k != nil && bytes.HasPrefix(k, []byte(prefix)); k, v = cursor.Next() {
			key := string(k)
			if latest, ok := pending[key]; ok {
				v = latest
				delete(pending, key)
			}
			visit(strings.TrimPrefix(key, prefix), v)
		}
		return nil
	})
	if err != nil {
		return err
	}
	keys := make([]string, 0, len(pending))
	for key := range pending {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		visit(strings.TrimPrefix(key, prefix), pending[key])
	}
	return nil
}

// WalkRouteCells streams every persisted cell so restoration can filter against
// retained rows/domains without materializing old, evicted records in memory.
func (s *Store) WalkRouteCells(config, group string, visit func(string, []byte)) error {
	return s.scanRouteRecords(KeyTypeRoute, config, group, visit)
}

// LoadRouteRows loads persisted per-row routing state (best proxy, tcp-probed
// flag) for all route keys in a group.  Returns a map of route key -> raw JSON
// PersistedRow.  Old databases without row metadata return an empty map.
func (s *Store) LoadRouteRows(config, group string) (map[string][]byte, error) {
	result := make(map[string][]byte)
	err := s.scanRouteRecords(KeyTypeRouteMeta, config, group, func(key string, data []byte) {
		result[key] = bytes.Clone(data)
	})
	return result, err
}

// SaveRouteTree writes a complete set of routing changes in one bbolt transaction.
// The catalog and per-domain proxy lists are the authoritative live sets.
func (s *Store) SaveRouteTree(config, group string, change RoutePersistence) error {
	ops := make([]StoreOperation, 0, len(change.Cells)+len(change.Rows)+1)
	appendValue := func(kind int, key string, value any) error {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		ops = append(ops, StoreOperation{Type: kind, Group: group, Config: config, Target: key, Data: data})
		return nil
	}
	for key, cell := range change.Cells {
		if err := appendValue(OpSaveRoute, key, cell); err != nil {
			return err
		}
	}
	for key, row := range change.Rows {
		if err := appendValue(OpSaveRouteMeta, key, row); err != nil {
			return err
		}
	}
	if change.Catalog != nil {
		if err := appendValue(OpSaveRouteMeta, RouteTableMetaKey, change.Catalog); err != nil {
			return err
		}
	}
	return s.BatchSave(ops)
}

// RestoreRouteTree reads only catalogued roots and leaves in the same DB view.
func (s *Store) RestoreRouteTree(config, group string, rt *RouteTable) error {
	if db == nil {
		return errors.New("DB Cache file load failed")
	}
	return db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			return nil
		}
		read := func(kind, key string, value any) bool {
			data := bucket.Get([]byte(FormatDBKey(kind, config, group, key)))
			return len(data) > 0 && json.Unmarshal(data, value) == nil
		}
		var catalog PersistedTable
		if !read(KeyTypeRouteMeta, RouteTableMetaKey, &catalog) {
			return nil
		}
		for _, root := range catalog.Rows {
			var row PersistedRow
			if !read(KeyTypeRouteMeta, root, &row) {
				continue
			}
			rt.RestoreRowMeta(root, row)
			for host, domain := range row.Domains {
				for _, node := range domain.Proxies {
					var cell PersistedCell
					if read(KeyTypeRoute, root+"/"+host+"/"+node, &cell) {
						rt.RestoreRow(root, host, node, cell)
					}
				}
			}
		}
		return nil
	})
}
