package statistic

import (
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
)

func addBucketBytes(r *activeRate, slot, bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updateLocked(slot, bytes)
}

func TestActiveRateThresholdAndSplitReads(t *testing.T) {
	var rate atomic.Int64
	r := newActiveRate(&rate, time.Now())
	addBucketBytes(r, 0, 512)
	addBucketBytes(r, 0, 512)
	if got := rate.Load(); got != 0 {
		t.Fatalf("exactly 1 KiB must remain excluded, got %d", got)
	}
	addBucketBytes(r, 0, 1)
	if got := rate.Load(); got != 10250 {
		t.Fatalf("threshold crossing must include earlier bytes, got %d", got)
	}
	addBucketBytes(r, 0, 1023)
	if got := rate.Load(); got != 20480 {
		t.Fatalf("same bucket must not be counted twice, got %d", got)
	}
	// A whole later bucket below the threshold contributes neither bytes nor time.
	addBucketBytes(r, 1, 1024)
	addBucketBytes(r, 2, 4096)
	if got := rate.Load(); got != 30720 { // (2048 + 4096) / 0.2s
		t.Fatalf("small bucket entered the average, got %d", got)
	}
}

func TestActiveRateAveragesLifetimeBucketsAndIgnoresIdleTime(t *testing.T) {
	var rate atomic.Int64
	r := newActiveRate(&rate, time.Now())
	addBucketBytes(r, 0, 10000)
	addBucketBytes(r, 1, 2000)
	if got := rate.Load(); got != 60000 {
		t.Fatalf("wanted average 60000, not peak 100000; got %d", got)
	}
	// A burst hours later still averages with the old activity, without storing
	// idle buckets or dropping the old observations after a one-second window.
	addBucketBytes(r, 360000, 3000)
	if got := rate.Load(); got != 50000 { // 15000 / (3 * 0.1s)
		t.Fatalf("idle time or window expiration changed the average: %d", got)
	}
	r.update(0)
	r.update(-1)
	if got := rate.Load(); got != 50000 {
		t.Fatalf("zero/failed I/O changed rate: %d", got)
	}
}

func TestActiveRatePartialFinalBucketIsAlreadyPublished(t *testing.T) {
	var rate atomic.Int64
	r := newActiveRate(&rate, time.Now())
	addBucketBytes(r, 0, 2000)
	addBucketBytes(r, 1, 3000)
	// Closing requires no timer tick or flush: the final qualifying bucket is
	// already included, and it contributes a full 100ms by definition.
	if got := rate.Load(); got != 25000 {
		t.Fatalf("final bucket missing: %d", got)
	}
}

func TestActiveRateConcurrentUpdatesAndPublication(t *testing.T) {
	var rate atomic.Int64
	r := newActiveRate(&rate, time.Now())
	const workers, updates, bytes = 16, 500, 2048
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < updates; j++ {
				r.update(bytes)
			}
		}()
	}
	wg.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	const total = workers * updates * bytes
	if r.qualifiedBytes != total {
		t.Fatalf("concurrent updates lost bytes: %d", r.qualifiedBytes)
	}
	want := int64(float64(total) / float64(r.activeBuckets) * 10)
	if got := rate.Load(); got != want {
		t.Fatalf("published rate is stale: got %d want %d", got, want)
	}
}
