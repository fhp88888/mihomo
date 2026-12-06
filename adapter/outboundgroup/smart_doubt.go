package outboundgroup

import (
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

const (
	smartDownloadSampleBytes = 32 * 1024
	smartDoubtExclusion      = 5 * time.Minute
)

var smartDoubtConnectionID atomic.Uint64

// disableDoubtNode excludes a node for a fixed period after a performance
// doubt. It uses its own host-status code, so it neither escalates like an
// HTTP refusal nor waits for the robots.txt probe, which cannot observe TTFB
// or throughput.
func (s *Smart) disableDoubtNode(metadata *C.Metadata, node string) {
	if s.store == nil {
		return
	}
	s.markNodeFailure(metadata, node, true, smart.HostStatusDoubt, smartDoubtExclusion)
}

func (s *Smart) nodeBlocked(domain, node string) bool {
	if s.store == nil {
		return false
	}
	nodes, blocked := s.store.GetHostStatus(s.Name(), s.configName, domain, s.maxFailedTimes)
	code := nodes[node]
	return code != 0 && (!blocked || code == 1)
}
