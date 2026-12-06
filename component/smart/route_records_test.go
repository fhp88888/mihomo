package smart

import (
	"bytes"
	"errors"
	"sort"
	"strings"

	"github.com/metacubex/bbolt"
)

// Test-only read-back helpers for persisted route records. Production restore
// reads the catalog directly in RestoreRouteTree.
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
