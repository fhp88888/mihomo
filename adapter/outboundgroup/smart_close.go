package outboundgroup

import (
	"sync"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/sing/common"
	"github.com/metacubex/sing/common/network"
)

// smartCloseConn finalizes observations only on full close. A write half-close
// may precede the entire response, so it must not freeze transfer statistics.
// Reads and writes remain replaceable to preserve the normal relay fast path.
type smartCloseConn struct {
	C.Conn
	once    sync.Once
	onClose func()
}

func (c *smartCloseConn) Close() error {
	c.once.Do(c.onClose)
	return c.Conn.Close()
}

func (c *smartCloseConn) CloseWrite() error {
	if writer, ok := common.Cast[network.WriteCloser](c.Conn); ok {
		return writer.CloseWrite()
	}
	return c.Close()
}

func (c *smartCloseConn) Upstream() any           { return c.Conn }
func (c *smartCloseConn) ReaderReplaceable() bool { return true }
func (c *smartCloseConn) WriterReplaceable() bool { return true }
