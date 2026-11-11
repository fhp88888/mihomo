package tcpstats

import (
	"net"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/lru"
)

// The sampler holds increments until the window clears this floor.
const (
	lossWindowMinSegs   = 64
	lossWindowMinBytes  = 64 << 10
	lossSamplerCapacity = 4096
)

// The interval is a variable so a test can shrink it instead of waiting it out.
var lossSamplerTTL = 30 * time.Minute

type Stats struct {
	BytesSent    uint64
	BytesRetrans uint64
	SegsOut      uint64
	RetransSegs  uint64
}

type lossSamplerEntry struct {
	segs         uint64 // counters at the last judged window
	retransSegs  uint64
	bytesSent    uint64
	bytesRetrans uint64
	updated      time.Time // the last read, so an idle socket expires
}

// LossSampler judges one socket's counters in windows: increments below the window floor
// are held and accumulate, and a judged window is consumed exactly once.
type LossSampler struct {
	mu      sync.Mutex
	entries *lru.LruCache[uint64, lossSamplerEntry]
}

func (s *Stats) LossRate() float64 {
	if s == nil {
		return 0
	}
	if s.SegsOut > 0 {
		return float64(s.RetransSegs) / float64(s.SegsOut)
	}
	if s.BytesSent > 0 {
		return float64(s.BytesRetrans) / float64(s.BytesSent)
	}
	return 0
}

func (s *Stats) TotalSent() uint64 {
	if s == nil {
		return 0
	}
	if s.SegsOut > 0 {
		return s.SegsOut
	}
	return s.BytesSent
}

func (s *Stats) TotalRetrans() uint64 {
	if s == nil {
		return 0
	}
	if s.RetransSegs > 0 || s.SegsOut > 0 {
		return s.RetransSegs
	}
	return s.BytesRetrans
}

func (s *Stats) meetsLossWindowFloor() bool {
	if s == nil {
		return false
	}
	if s.SegsOut > 0 {
		return s.SegsOut >= lossWindowMinSegs
	}
	return s.BytesSent >= lossWindowMinBytes
}

// Sample reads and consumes a socket snapshot in order, including when multiple
// streams close concurrently on the same connection.
func (s *LossSampler) Sample(conn net.Conn) (*Stats, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stats, source := GetTCPStatsWithSource(conn)
	return s.consume(source, stats, time.Now()), source
}

func (s *LossSampler) consume(source uint64, stats *Stats, now time.Time) *Stats {
	if stats == nil {
		return nil
	}
	if source == 0 {
		// no identity to accumulate on, judge the read itself once it clears the floor
		if stats.meetsLossWindowFloor() {
			return stats
		}
		return nil
	}

	if s.entries == nil {
		s.entries = lru.New(lru.WithSize[uint64, lossSamplerEntry](lossSamplerCapacity))
	}

	entry, known := s.entries.Get(source)
	if known && (stats.SegsOut < entry.segs ||
		stats.RetransSegs < entry.retransSegs ||
		stats.BytesSent < entry.bytesSent ||
		stats.BytesRetrans < entry.bytesRetrans) {
		known = false // counters going backwards mean the pointer now holds a fresh socket
	}
	if known && now.Sub(entry.updated) > lossSamplerTTL {
		known = false // a long gap rereads the lifetime counters of a possibly new socket
	}
	if !known {
		entry = lossSamplerEntry{}
	}
	entry.updated = now

	window := Stats{
		SegsOut:      stats.SegsOut - entry.segs,
		RetransSegs:  stats.RetransSegs - entry.retransSegs,
		BytesSent:    stats.BytesSent - entry.bytesSent,
		BytesRetrans: stats.BytesRetrans - entry.bytesRetrans,
	}
	if !window.meetsLossWindowFloor() {
		s.entries.Set(source, entry) // keep the anchor while the window accumulates
		return nil
	}

	s.entries.Set(source, lossSamplerEntry{
		segs:         stats.SegsOut,
		retransSegs:  stats.RetransSegs,
		bytesSent:    stats.BytesSent,
		bytesRetrans: stats.BytesRetrans,
		updated:      now,
	})
	return &window
}
