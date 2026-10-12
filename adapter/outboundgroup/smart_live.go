package outboundgroup

import (
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/buf"
	C "github.com/metacubex/mihomo/constant"
)

const (
	smartLiveWarmupBytes = 8 * 1024
	smartLiveMinBytes    = 32 * 1024
	smartLiveMinWindow   = 100 * time.Millisecond
	smartLiveIdleGap     = 500 * time.Millisecond
	smartLiveMaxWindow   = 2 * time.Second
)

// smartTransferWindow measures delivered bytes during active transfer, not
// bytes divided by connection age. The first chunk anchors a window and is
// excluded: its delivery duration is unknown, especially after an idle gap.
// Sparse/small traffic is unknown throughput, rather than a zero-speed sample.
type smartTransferWindow struct {
	warmup int
	start  time.Time
	last   time.Time
	bytes  int
}

func (w *smartTransferWindow) observe(n int, now time.Time) float64 {
	if n <= 0 {
		return 0
	}
	if w.warmup < smartLiveWarmupBytes {
		w.warmup += n
		if w.warmup < smartLiveWarmupBytes {
			return 0
		}
	}
	if w.start.IsZero() || now.Sub(w.last) > smartLiveIdleGap || now.Sub(w.start) > smartLiveMaxWindow {
		w.start, w.last, w.bytes = now, now, 0
		return 0
	}
	w.last = now
	w.bytes += n
	elapsed := now.Sub(w.start)
	if w.bytes < smartLiveMinBytes || elapsed < smartLiveMinWindow {
		return 0
	}
	rate := float64(w.bytes) / elapsed.Seconds()
	w.start, w.bytes = now, 0
	return rate
}

// No per-connection timer or goroutine: idle connections produce no samples.
// Both directions are measured independently so an idle request stream cannot
// dilute an active response stream (or vice versa).
type smartLiveConn struct {
	C.Conn
	mu       sync.Mutex
	download smartTransferWindow
	upload   smartTransferWindow
	stopped  bool
	feedback func(float64)
}

func (c *smartLiveConn) observe(n int, download bool, now time.Time) {
	if n <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return
	}
	window := &c.upload
	if download {
		window = &c.download
	}
	if rate := window.observe(n, now); rate > 0 {
		// Serialize feedback with stop: close/half-close must not publish an
		// idle tail or allow an in-flight read to update the route afterwards.
		c.feedback(rate)
	}
}

func (c *smartLiveConn) stop() {
	c.mu.Lock()
	c.stopped = true
	c.mu.Unlock()
}

func (c *smartLiveConn) Read(p []byte) (n int, err error) {
	n, err = c.Conn.Read(p)
	c.observe(n, true, time.Now())
	return
}

func (c *smartLiveConn) ReadBuffer(buffer *buf.Buffer) (err error) {
	before := buffer.Len()
	err = c.Conn.ReadBuffer(buffer)
	c.observe(buffer.Len()-before, true, time.Now())
	return
}

func (c *smartLiveConn) Write(p []byte) (n int, err error) {
	n, err = c.Conn.Write(p)
	c.observe(n, false, time.Now())
	return
}

func (c *smartLiveConn) WriteBuffer(buffer *buf.Buffer) (err error) {
	n := buffer.Len() // WriteBuffer may release the buffer.
	err = c.Conn.WriteBuffer(buffer)
	if err == nil {
		c.observe(n, false, time.Now())
	}
	return
}

// Preserve encryption headroom/upstream metadata, but never unwrap the relay
// past this observer after the first read/write callback has completed.
func (c *smartLiveConn) Upstream() any           { return c.Conn }
func (c *smartLiveConn) ReaderReplaceable() bool { return false }
func (c *smartLiveConn) WriterReplaceable() bool { return false }

var _ C.Conn = (*smartLiveConn)(nil)
