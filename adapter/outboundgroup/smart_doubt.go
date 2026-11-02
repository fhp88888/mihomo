package outboundgroup

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	smartDownloadSampleBytes     = 32 * 1024
	smartDownloadValidationBytes = 3 * smartDownloadSampleBytes
)

var smartDoubtConnectionID atomic.Uint64

func (s *Smart) evaluateDoubtTTFB(key, domain, best, candidate string, ttfb int64, baseline smart.Doubt) {
	// Download doubts require transfer evidence, even when first-byte improved.
	if best == candidate || baseline.Download || !baseline.TTFB || baseline.RecentTTFB <= 0 || ttfb <= 0 {
		return
	}
	if s.routeTable.AllowTTFBPromotion(key, domain, candidate, time.Now()) && float64(ttfb)+math.Max(smartPromotionMinGainMs, baseline.RecentTTFB*.15) < baseline.RecentTTFB && s.routeTable.PromoteDoubtBest(key, domain, best, candidate, baseline.Generation, false) {
		log.Infoln("[SmartDoubt] promoted target=%s incumbent=%s candidate=%s reason=ttfb before=%.0fms after=%dms", domain, best, candidate, baseline.RecentTTFB, ttfb)
	}
}

func (s *Smart) evaluateDoubtDownload(key, domain, best, candidate string, ttfb int64, speed float64, baseline smart.Doubt) {
	if best == candidate || !(baseline.Download || baseline.DownloadValidated) || baseline.RecentSpeed <= 0 || baseline.RecentTTFB <= 0 || ttfb <= 0 {
		return
	}
	// Require a material throughput improvement and bound response regression.
	ttfbLimit := baseline.RecentTTFB + math.Max(100, baseline.RecentTTFB*.3)
	if baseline.TTFB {
		ttfbLimit = baseline.RecentTTFB - smartPromotionMinGainMs
	}
	if speed > baseline.RecentSpeed*1.3 && float64(ttfb) <= ttfbLimit && s.routeTable.PromoteDoubtBest(key, domain, best, candidate, baseline.Generation, true) {
		log.Infoln("[SmartDoubt] promoted target=%s incumbent=%s candidate=%s reason=download before=%.0fB/s after=%.0fB/s ttfb=%dms", domain, best, candidate, baseline.RecentSpeed, speed, ttfb)
	}
}

// Share the existing host exclusion timer and recovery with HTTP probes.
func (s *Smart) disableDoubtNode(metadata *C.Metadata, node string) {
	if s.store == nil {
		return
	}
	m := metadata.Clone()
	m.WildcardTarget = routeDomain(m)
	m.SmartTarget = m.WildcardTarget
	s.markNodeFailure(m, node, true, true, blockCodeAnswer, 5*time.Minute)
}

func (s *Smart) nodeBlocked(domain, node string) bool {
	if s.store == nil {
		return false
	}
	nodes, blocked := s.store.GetHostStatus(s.Name(), s.configName, domain, s.maxFailedTimes)
	code := nodes[node]
	return code != 0 && (!blocked || code == 1)
}
