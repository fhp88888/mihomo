package outboundgroup

import (
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"syscall"
	"testing"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

// fakeTracker implements statistic.Tracker by embedding the nil interface and
// only overriding Info(). markEarlyDeath only calls Info(), so the embedded
// methods are never invoked.
type fakeTracker struct {
	statistic.Tracker
	info *statistic.TrackerInfo
}

func (f *fakeTracker) Info() *statistic.TrackerInfo { return f.info }

func newFakeTracker(upload, download int64) *fakeTracker {
	return &fakeTracker{
		info: &statistic.TrackerInfo{
			UploadTotal:   atomic.NewInt64(upload),
			DownloadTotal: atomic.NewInt64(download),
		},
	}
}

func TestCheckEarlyDeath(t *testing.T) {
	const key = "TARGET:example.com"
	const proxyName = "p1"

	setup := func() (*Smart, float64) {
		rt := smart.NewRouteTable(smart.DefaultMaxRows)
		rt.UpdateLatency(key, "example.com", proxyName, 0)
		s := &Smart{routeTable: rt}
		return s, routeFailedCount(t, rt, key, "example.com", proxyName)
	}

	t.Run("early death marks failed", func(t *testing.T) {
		s, before := setup()
		s.checkEarlyDeath(key, "example.com", proxyName, errors.New("connection reset by peer"), 100, nil)
		s.confirmFailures("witness")
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before+0.8 {
			t.Fatalf("FailedCount = %v, want %v", got, before+0.8)
		}
	})

	t.Run("EOF is ignored", func(t *testing.T) {
		s, before := setup()
		s.checkEarlyDeath(key, "example.com", proxyName, io.EOF, 100, nil)
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before {
			t.Fatalf("FailedCount = %v, want %v", got, before)
		}
	})

	t.Run("RST is left to checkResetByPeer", func(t *testing.T) {
		s, before := setup()
		// RST is the primary signal handled by checkResetByPeer (0.4); early
		// death must not add its 0.8 on top.
		err := &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
		s.checkEarlyDeath(key, "example.com", proxyName, err, 100, nil)
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before {
			t.Fatalf("FailedCount = %v, want %v", got, before)
		}
	})

	t.Run("nil error is ignored", func(t *testing.T) {
		s, before := setup()
		s.checkEarlyDeath(key, "example.com", proxyName, nil, 100, nil)
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before {
			t.Fatalf("FailedCount = %v, want %v", got, before)
		}
	})

	t.Run("bidirectional data is ignored", func(t *testing.T) {
		s, before := setup()
		// A full request/response exchange (both upload and download) means the
		// connection survived its first byte — not an early death.
		s.checkEarlyDeath(key, "example.com", proxyName, errors.New("connection reset by peer"), 100, newFakeTracker(1024, 512))
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before {
			t.Fatalf("FailedCount = %v, want %v", got, before)
		}
	})

	t.Run("one-way data is still early death", func(t *testing.T) {
		s, before := setup()
		// Only upload flowed, no download — the response never arrived, so the
		// connection died before completing the exchange.
		s.checkEarlyDeath(key, "example.com", proxyName, errors.New("connection reset by peer"), 100, newFakeTracker(1024, 0))
		s.confirmFailures("witness")
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before+0.8 {
			t.Fatalf("FailedCount = %v, want %v", got, before+0.8)
		}
	})

	t.Run("slow failure is ignored", func(t *testing.T) {
		s, before := setup()
		slow := smartEarlyDeathLatencyLimit.Milliseconds() + 1000
		s.checkEarlyDeath(key, "example.com", proxyName, errors.New("connection reset by peer"), slow, nil)
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before {
			t.Fatalf("FailedCount = %v, want %v", got, before)
		}
	})
}

func TestCheckResetByPeer(t *testing.T) {
	const key = "TARGET:example.com"
	const proxyName = "p1"

	setup := func() (*Smart, float64) {
		rt := smart.NewRouteTable(smart.DefaultMaxRows)
		rt.UpdateLatency(key, "example.com", proxyName, 0)
		s := &Smart{routeTable: rt}
		return s, routeFailedCount(t, rt, key, "example.com", proxyName)
	}

	t.Run("ECONNRESET marks failed", func(t *testing.T) {
		s, before := setup()
		// Realistic error chain: *net.OpError wrapping *os.SyscallError wrapping syscall.ECONNRESET.
		err := &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
		s.checkResetByPeer(key, "example.com", proxyName, err)
		// RST carries a lighter 0.4 penalty, not the full early-death 0.8.
		s.confirmFailures("witness")
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before+0.4 {
			t.Fatalf("FailedCount = %v, want %v", got, before+0.4)
		}
	})

	t.Run("non-reset error is ignored", func(t *testing.T) {
		s, before := setup()
		s.checkResetByPeer(key, "example.com", proxyName, errors.New("connection closed"))
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before {
			t.Fatalf("FailedCount = %v, want %v", got, before)
		}
	})

	t.Run("EOF is ignored", func(t *testing.T) {
		s, before := setup()
		s.checkResetByPeer(key, "example.com", proxyName, io.EOF)
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before {
			t.Fatalf("FailedCount = %v, want %v", got, before)
		}
	})

	t.Run("nil error is ignored", func(t *testing.T) {
		s, before := setup()
		s.checkResetByPeer(key, "example.com", proxyName, nil)
		if got := routeFailedCount(t, s.routeTable, key, "example.com", proxyName); got != before {
			t.Fatalf("FailedCount = %v, want %v", got, before)
		}
	})
}

func TestRouteKey(t *testing.T) {
	for _, tc := range []struct {
		metadata     C.Metadata
		root, domain string
	}{
		{C.Metadata{Host: "V2.Load.API.Example.CO.UK.", DstIPASN: "64500"}, "example.co.uk", "load.api.example.co.uk"},
		{C.Metadata{Host: "api.example.com", DstIPASN: "unknown"}, "example.com", "api.example.com"},
		{C.Metadata{DstIP: netip.MustParseAddr("192.0.2.10"), DstIPASN: "64501"}, "192.0.2.10", "192.0.2.10"},
		{C.Metadata{DstIP: netip.MustParseAddr("2001:db8::10")}, "2001:db8::10", "2001:db8::10"},
	} {
		if root, domain := routeKey(&tc.metadata), routeDomain(&tc.metadata); root != tc.root || domain != tc.domain {
			t.Errorf("root/domain = %s/%s, want %s/%s", root, domain, tc.root, tc.domain)
		}
	}
}

func TestSmartRouteRetainsHostnameForIPDial(t *testing.T) {
	for _, mode := range []C.DNSMode{C.DNSMapping, C.DNSHosts} {
		metadata := (&C.Metadata{
			Host: "v2.load.api.example.com", DstIP: netip.MustParseAddr("192.0.2.10"), DNSMode: mode,
		}).Pure()
		if metadata.String() != "192.0.2.10" {
			t.Fatalf("outbound target changed: %s", metadata.String())
		}
		if root, domain := routeKey(metadata), routeDomain(metadata); root != "example.com" || domain != "load.api.example.com" {
			t.Fatalf("known hostname fell back to IP bucket: %s/%s", root, domain)
		}
	}
}

// TestRouteDomain verifies that the per-domain key is the full hostname,
// not the broader effective target or the rule descriptor in SmartTarget.
// This must match the conn-size bucket written by wrapTCPConn's close callback
// so routing state and conn-size land in the same domainCell.
func TestRouteDomain(t *testing.T) {
	ip, err := netip.ParseAddr("1.2.3.4")
	if err != nil {
		t.Fatal(err)
	}

	// Rule-matched traffic: SmartTarget is a rule descriptor, but the domain
	// key remains the actual hostname.
	m := &C.Metadata{Host: "www.example.com", DstIP: ip, SmartTarget: "DomainSuffix [example.com]"}
	if got := routeDomain(m); got != "www.example.com" {
		t.Fatalf("routeDomain = %q, want %q", got, "www.example.com")
	}

	// Hosts that share an effective target must retain independent Best cells.
	rt := smart.NewRouteTable(10)
	key := "TARGET:*.gov-tw.test"
	for host, best := range map[string]string{
		"gov-tw.test":             "tw-ss-1",
		"WWW.gov-tw.test.":        "sg-ss-2",
		"data.gov-tw.test":        "tw-ss-2",
		"www.service.gov-tw.test": "jp-ss-1",
	} {
		m.Host = host
		rt.SetBestProxyAndTCPProbed(key, routeDomain(m), best)
	}
	for host, want := range map[string]string{
		"gov-tw.test":             "tw-ss-1",
		"www.gov-tw.test":         "sg-ss-2",
		"data.gov-tw.test":        "tw-ss-2",
		"www.service.gov-tw.test": "jp-ss-1",
	} {
		m.Host = host
		if got, ok := rt.GetBestProxy(key, routeDomain(m)); !ok || got != want {
			t.Fatalf("Best for %s = %q, %v; want %q", host, got, ok, want)
		}
	}
	if smart.DomainTreeSimilarity("www.gov-tw.test", "data.gov-tw.test") == 0 {
		t.Fatal("related hosts should still share domain-tree prior evidence")
	}

	// IP-only traffic falls back to the IP.
	m = &C.Metadata{Host: "", DstIP: ip, SmartTarget: ""}
	if got := routeDomain(m); got != "1.2.3.4" {
		t.Fatalf("routeDomain(ip-only) = %q, want %q", got, "1.2.3.4")
	}
}
