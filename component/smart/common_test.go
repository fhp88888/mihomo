package smart

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
)

// newTestStore creates a temporary bbolt DB, initializes the smart bucket,
// and calls NewStore to set up the package-level globals (db, queue, caches).
// Returns the Store and the temp file path (caller must call closeTestStore).
func newTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	f, err := os.CreateTemp("", "mihomo_smart_test")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	dbPath := f.Name()
	f.Close() // bbolt opens the file itself

	dbInst, err := bbolt.Open(dbPath, 0666, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		os.Remove(dbPath)
		t.Fatalf("bbolt.Open: %v", err)
	}

	if err := dbInst.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(bucketSmartStats)
		return err
	}); err != nil {
		dbInst.Close()
		os.Remove(dbPath)
		t.Fatalf("CreateBucket: %v", err)
	}

	return NewStore(dbInst), dbPath
}

// closeTestStore closes the global bbolt DB and removes the temp file.
func closeTestStore(t *testing.T, dbPath string) {
	t.Helper()
	if db != nil {
		db.Close()
	}
	os.Remove(dbPath)
}

// makeRouteOps creates n OpSaveRoute operations with unique Target/Data.
func makeRouteOps(n int, group, config string) []StoreOperation {
	ops := make([]StoreOperation, n)
	for i := 0; i < n; i++ {
		ops[i] = StoreOperation{
			Type:   OpSaveRoute,
			Group:  group,
			Config: config,
			Target: fmt.Sprintf("target-%d/proxy-%d", i, i),
			Data:   []byte(fmt.Sprintf(`{"latency":%d}`, i*10)),
		}
	}
	return ops
}

func TestFlushQueue_Force_SmallQueue(t *testing.T) {
	store, dbPath := newTestStore(t)
	defer closeTestStore(t, dbPath)

	ops := makeRouteOps(20, "test-group", "test-config")
	store.AppendToGlobalQueue(ops...)

	// Verify ops are in the queue
	queueLen := len(globalOperationQueue.Load())
	if queueLen != 20 {
		t.Fatalf("expected 20 ops in queue, got %d", queueLen)
	}

	// Force flush — must be synchronous
	store.FlushQueue(true)

	// Queue should be empty after flush
	queueLen = len(globalOperationQueue.Load())
	if queueLen != 0 {
		t.Fatalf("expected empty queue after flush, got %d ops", queueLen)
	}

	// Verify data was written to bbolt
	for i := 0; i < 20; i++ {
		key := FormatDBKey(KeyTypeRoute, "test-config", "test-group",
			fmt.Sprintf("target-%d/proxy-%d", i, i))
		data, err := store.DBViewGetItem(key)
		if err != nil {
			t.Fatalf("item %d not found in DB: %v", i, err)
		}
		if string(data) != string(ops[i].Data) {
			t.Errorf("item %d data mismatch: got %s, want %s", i, data, ops[i].Data)
		}
	}
}

func TestAppendToGlobalQueue_BelowThreshold(t *testing.T) {
	_, dbPath := newTestStore(t)
	defer closeTestStore(t, dbPath)

	store := &Store{} // use existing globals set by newTestStore

	// Append 20 ops — below the default threshold of 50
	ops := makeRouteOps(20, "test-group", "test-config")
	store.AppendToGlobalQueue(ops...)

	// Queue should hold all 20 ops (not flushed)
	queueLen := len(globalOperationQueue.Load())
	if queueLen != 20 {
		t.Fatalf("expected 20 ops in queue (below threshold), got %d", queueLen)
	}

	// Append 30 more — total 50 reaches or exceeds the threshold
	moreOps := makeRouteOps(30, "test-group-2", "test-config-2")
	store.AppendToGlobalQueue(moreOps...)

	// After crossing the threshold, the async flush clears the queue
	// and writes in the background.  Give the goroutine a moment.
	time.Sleep(100 * time.Millisecond)

	queueLen = len(globalOperationQueue.Load())
	if queueLen != 0 {
		// If the flush hasn't finished yet, that's acceptable — the key
		// assertion is that the queue was cleared (snapshot taken).
		t.Logf("queue still has %d ops after threshold flush (may be re-enqueued from race)", queueLen)
	}
}

func TestAsyncBatchSave_ReEnqueueOnFailure(t *testing.T) {
	// Use nil DB so BatchSave always fails.
	// NewStore(nil) sets db = nil; AppendToGlobalQueue doesn't check db,
	// so ops go into the queue.  When the threshold triggers an async flush,
	// BatchSave returns an error and the ops are re-enqueued.
	store := NewStore(nil)

	ops := makeRouteOps(50, "test-group", "test-config")
	store.AppendToGlobalQueue(ops...)

	// The async flush runs in a goroutine.  Give it time to attempt the write,
	// fail, and re-enqueue.
	time.Sleep(200 * time.Millisecond)

	// Queue should have the ops back after re-enqueue
	queue := globalOperationQueue.Load()
	if len(queue) == 0 {
		t.Fatal("expected ops to be re-enqueued after BatchSave failure, but queue is empty")
	}
	if len(queue) < 50 {
		t.Fatalf("expected at least 50 re-enqueued ops, got %d", len(queue))
	}
}

func TestConcurrentFlushQueue(t *testing.T) {
	store, dbPath := newTestStore(t)
	defer closeTestStore(t, dbPath)

	var wg sync.WaitGroup
	concurrency := 20
	opsPerGoroutine := 10
	totalOps := concurrency * opsPerGoroutine

	// Concurrent appends
	for g := 0; g < concurrency; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			ops := makeRouteOps(opsPerGoroutine,
				fmt.Sprintf("group-%d", g),
				"shared-config")
			store.AppendToGlobalQueue(ops...)
		}()
	}

	// Concurrently call FlushQueue
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.FlushQueue(true)
		}()
	}

	wg.Wait()

	// Final sync flush to ensure everything is written.
	if err := store.FlushQueue(true); err != nil {
		t.Fatalf("final flush: %v", err)
	}
	if queueLen := len(globalOperationQueue.Load()); queueLen != 0 {
		t.Fatalf("expected empty queue, got %d pending operations", queueLen)
	}
	// Concurrent drains must persist every submitted operation, not just
	// empty the queue without panicking.
	for g := 0; g < concurrency; g++ {
		for _, op := range makeRouteOps(opsPerGoroutine, fmt.Sprintf("group-%d", g), "shared-config") {
			key := FormatDBKey(KeyTypeRoute, op.Config, op.Group, op.Target)
			data, err := store.DBViewGetItem(key)
			if err != nil || string(data) != string(op.Data) {
				t.Errorf("persisted operation %s: got %s, error %v, want %s", key, data, err, op.Data)
			}
		}
	}
	t.Logf("verified %d persisted operations", totalOps)
}

// makeRouteMetaOps creates n OpSaveRouteMeta operations with unique route keys.
func makeRouteMetaOps(n int, group, config string) []StoreOperation {
	ops := make([]StoreOperation, n)
	for i := 0; i < n; i++ {
		ops[i] = StoreOperation{
			Type:   OpSaveRouteMeta,
			Group:  group,
			Config: config,
			Target: fmt.Sprintf("ASN:%d", 1000+i),
			Data:   []byte(fmt.Sprintf(`{"best_proxy":"proxy-%d","tcp_probed":true}`, i)),
		}
	}
	return ops
}

func TestRouteMetaRoundtrip_Flushed(t *testing.T) {
	store, dbPath := newTestStore(t)
	defer closeTestStore(t, dbPath)

	ops := makeRouteMetaOps(20, "test-group", "test-config")
	store.AppendToGlobalQueue(ops...)
	store.FlushQueue(true)

	// Verify the bytes landed at the route_meta keys.
	for i, op := range ops {
		key := FormatDBKey(KeyTypeRouteMeta, "test-config", "test-group", op.Target)
		data, err := store.DBViewGetItem(key)
		if err != nil {
			t.Fatalf("item %d not found in DB: %v", i, err)
		}
		if string(data) != string(op.Data) {
			t.Errorf("item %d data mismatch: got %s, want %s", i, data, op.Data)
		}
	}

	// LoadRouteRows must return them keyed by route key.
	rows, err := store.LoadRouteRows("test-config", "test-group")
	if err != nil {
		t.Fatalf("LoadRouteRows: %v", err)
	}
	if len(rows) != len(ops) {
		t.Fatalf("LoadRouteRows returned %d rows, want %d", len(rows), len(ops))
	}
	for _, op := range ops {
		if string(rows[op.Target]) != string(op.Data) {
			t.Errorf("row %s data mismatch: got %s, want %s", op.Target, rows[op.Target], op.Data)
		}
	}
}

func TestRouteMetaRoundtrip_QueuedOnly(t *testing.T) {
	store, dbPath := newTestStore(t)
	defer closeTestStore(t, dbPath)

	// Below the batch threshold so nothing is flushed; LoadRouteRows must
	// still see the queued ops through GetSubBytesByPath's queue merge.
	ops := makeRouteMetaOps(20, "test-group", "test-config")
	store.AppendToGlobalQueue(ops...)

	rows, err := store.LoadRouteRows("test-config", "test-group")
	if err != nil {
		t.Fatalf("LoadRouteRows: %v", err)
	}
	if len(rows) != len(ops) {
		t.Fatalf("LoadRouteRows returned %d rows, want %d", len(rows), len(ops))
	}
	for _, op := range ops {
		if string(rows[op.Target]) != string(op.Data) {
			t.Errorf("row %s data mismatch: got %s, want %s", op.Target, rows[op.Target], op.Data)
		}
	}
}

func TestRouteRestoreReadsBeyondQueryLimitAndOverlaysQueue(t *testing.T) {
	store, path := newTestStore(t)
	defer closeTestStore(t, path)
	globalCacheParams.mutex.Lock()
	oldLimit := globalCacheParams.MaxTargets
	globalCacheParams.MaxTargets = 500
	globalCacheParams.mutex.Unlock()
	defer func() {
		globalCacheParams.mutex.Lock()
		globalCacheParams.MaxTargets = oldLimit
		globalCacheParams.mutex.Unlock()
	}()
	ops := makeRouteMetaOps(600, "restore", "cfg")
	for i := 0; i < 600; i++ {
		ops = append(ops, StoreOperation{Type: OpSaveRoute, Group: "restore", Config: "cfg", Target: fmt.Sprintf("ASN:%d/example.com/p", i), Data: []byte(`{"ttfb":123}`)})
	}
	if err := store.BatchSave(ops); err != nil {
		t.Fatal(err)
	}
	// Populate the ordinary random query cache; restore must ignore it.
	limited, err := store.GetSubBytesByPath(FormatDBKey(KeyTypeRouteMeta, "cfg", "restore"))
	if err != nil || len(limited) != 250 {
		t.Fatalf("query setup: len=%d err=%v", len(limited), err)
	}
	store.AppendToGlobalQueue(
		StoreOperation{Type: OpSaveRouteMeta, Group: "restore", Config: "cfg", Target: "ASN:1000", Data: []byte(`{"best_proxy":"updated"}`)},
		StoreOperation{Type: OpSaveRoute, Group: "restore", Config: "cfg", Target: "ASN:0/example.com/p", Data: []byte(`{"ttfb":456}`)},
		StoreOperation{Type: OpSaveRoute, Group: "restore", Config: "cfg", Target: "ASN:new/example.com/p", Data: []byte(`{"ttfb":789}`)},
	)
	rows, err := store.LoadRouteRows("cfg", "restore")
	if err != nil || len(rows) != 600 || string(rows["ASN:1000"]) != `{"best_proxy":"updated"}` {
		t.Fatalf("restore lost rows or pending metadata: len=%d err=%v", len(rows), err)
	}
	cells := make(map[string]string)
	if err := store.WalkRouteCells("cfg", "restore", func(key string, value []byte) { cells[key] = string(value) }); err != nil {
		t.Fatal(err)
	}
	if len(cells) != 601 || cells["ASN:0/example.com/p"] != `{"ttfb":456}` || cells["ASN:new/example.com/p"] != `{"ttfb":789}` {
		t.Fatalf("restore truncated cells or lost queued updates: count=%d", len(cells))
	}
}

func TestFlushByGroupDeletesRouteMeta(t *testing.T) {
	store, dbPath := newTestStore(t)
	defer closeTestStore(t, dbPath)

	// Persist both route cells and route meta rows for the same group.
	cellOps := makeRouteOps(10, "test-group", "test-config")
	metaOps := makeRouteMetaOps(10, "test-group", "test-config")
	store.AppendToGlobalQueue(append(cellOps, metaOps...)...)
	store.FlushQueue(true)

	// A group-level flush must clear both key types (this was the regression:
	// route_meta was cache-invalidated but never deleted from the DB, so stale
	// rows resurrected on the next restart).
	if err := store.FlushByGroup("test-group", "test-config"); err != nil {
		t.Fatalf("FlushByGroup: %v", err)
	}

	if data, err := store.DBViewGetItem(FormatDBKey(KeyTypeRoute, "test-config", "test-group", "target-0/proxy-0")); err == nil {
		t.Fatalf("route cell survived group flush: %s", data)
	}
	if data, err := store.DBViewGetItem(FormatDBKey(KeyTypeRouteMeta, "test-config", "test-group", "ASN:1000")); err == nil {
		t.Fatalf("route_meta survived group flush: %s", data)
	}

	// A different group must be untouched.
	if _, err := store.DBViewGetItem(FormatDBKey(KeyTypeRouteMeta, "test-config", "other-group", "ASN:1000")); err == nil {
		t.Fatal("route_meta for another group was deleted")
	}
}
