package callback

import (
	"sync"

	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
)

type firstWriteCallBackConn struct {
	C.Conn
	callback func(error)
	onData   func([]byte) // optional; sees the first payload before it is written
	written  bool

	closeOnce sync.Once
	closeErr  error
}

func (c *firstWriteCallBackConn) Write(b []byte) (n int, err error) {
	if !c.written && c.onData != nil {
		c.onData(b)
	}
	defer func() {
		if !c.written {
			c.written = true
			if c.callback != nil {
				c.callback(err)
			}
		}
	}()
	return c.Conn.Write(b)
}

func (c *firstWriteCallBackConn) WriteBuffer(buffer *buf.Buffer) (err error) {
	if !c.written && c.onData != nil {
		c.onData(buffer.Bytes())
	}
	defer func() {
		if !c.written {
			c.written = true
			if c.callback != nil {
				c.callback(err)
			}
		}
	}()
	return c.Conn.WriteBuffer(buffer)
}

// Close forwards once: chained layers may close the same conn several times.
func (c *firstWriteCallBackConn) Close() error {
	c.closeOnce.Do(func() { c.closeErr = c.Conn.Close() })
	return c.closeErr
}

func (c *firstWriteCallBackConn) Upstream() any {
	return c.Conn
}

func (c *firstWriteCallBackConn) WriterReplaceable() bool {
	return c.written
}

func (c *firstWriteCallBackConn) ReaderReplaceable() bool {
	return true
}

func (c *firstWriteCallBackConn) WriterPossiblyReplaceable() bool {
	return !c.written
}

var _ N.ExtendedConn = (*firstWriteCallBackConn)(nil)

func NewFirstWriteCallBackConn(c C.Conn, callback func(error)) C.Conn {
	return &firstWriteCallBackConn{
		Conn:     c,
		callback: callback,
		written:  false,
	}
}

// NewFirstWriteDataCallBackConn is NewFirstWriteCallBackConn that also hands
// the first payload to onData before it is written. onData must not retain b.
func NewFirstWriteDataCallBackConn(c C.Conn, onData func([]byte), callback func(error)) C.Conn {
	return &firstWriteCallBackConn{
		Conn:     c,
		callback: callback,
		onData:   onData,
	}
}
