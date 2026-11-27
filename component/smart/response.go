package smart

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/metacubex/http"
)

const (
	responseProbeDownloadThresholdMB = 0.03

	ProbeTimeout = 8 * time.Second

	probePerTargetPerMinute = 6

	probeGlobalPerMinute = 120
	probeGlobalBurst     = 10
	probeMaxInflight     = 4

	probeHostRefusalThreshold = 3

	probeMaxEntries = 4096
	probePath       = "/robots.txt"

	ProbeBodyLimit = 4096

	// a refusal page is usually sent at once, waiting longer is not worth the probe
	ProbeBodyWait = time.Second

	probeMaxBlockTTL = 30 * time.Minute

	ReasonForbidden   = "forbidden"
	ReasonOriginError = "origin error"
	ReasonEdgeError   = "edge error"
)

// The intervals are variables so a test can shrink them instead of waiting them out.
var (
	probeDefaultBlockTTL   = 10 * time.Minute
	probeTransientBlockTTL = 5 * time.Minute
	probeRegionalBlockTTL  = 30 * time.Minute
	probeMinBlockTTL       = 60 * time.Second

	probeMinIntervalPerNode      = 120 * time.Second
	probeMinIntervalAfterFailure = 30 * time.Second
	probeRecentFailureWindow     = 10 * time.Minute
	probeHostRefusalWindow       = time.Hour
	probeHostBackoff             = 30 * time.Minute
)

var (
	globalProbeThrottle struct {
		mu         sync.Mutex
		tokens     float64
		lastRefill time.Time
	}

	probeInflight = make(chan struct{}, probeMaxInflight)
)

type VerdictAction uint8

const (
	VerdictIgnore VerdictAction = iota
	VerdictReachable
	VerdictRecord
)

type (
	Verdict struct {
		Action         VerdictAction
		TTL            time.Duration
		Reason         string
		ControlSuccess bool
	}

	ProbeResult struct {
		StatusCode int
		Header     http.Header
		Body       []byte
	}

	StatusProber interface {
		StatusProbe(ctx context.Context, rawURL string, pinnedIP netip.Addr) (*ProbeResult, error)
	}

	probeNodeState struct {
		lastProbe   time.Time
		lastFailure time.Time
	}

	probeNodeKey struct {
		target string
		node   string
	}

	probeWindow struct {
		start time.Time
		count int
	}

	probeHostState struct {
		refusals  map[string]time.Time
		updated   time.Time
		until     time.Time
		probation bool
	}

	ProbeThrottle struct {
		mu      sync.Mutex
		nodes   map[probeNodeKey]*probeNodeState
		targets map[string]*probeWindow
		hosts   map[string]*probeHostState
	}
)

// ClassifyResponse turns the answer of a node into a verdict: only what identifies the node
// itself may record a block, a redirect that leaves the host must neither record nor clear.
func ClassifyResponse(status int, header http.Header, body []byte, now time.Time) Verdict {
	switch {
	case isChallenge(header):
		return record(probeDefaultBlockTTL, "challenge")
	case status == http.StatusTooManyRequests:
		return record(rateLimitTTL(header, now), "rate limited")
	case status == http.StatusForbidden && isRateLimited(header, now):
		return record(rateLimitTTL(header, now), "rate limited")
	case status == http.StatusOK && strings.TrimSpace(header.Get("X-Ratelimit-Remaining")) == "0":
		return record(rateLimitTTL(header, now), "quota exhausted")
	case IsRegionUnavailableText(body):
		return record(probeRegionalBlockTTL, ReasonRegionUnavailable)
	// 403 for unknwon reason
	// case status == http.StatusForbidden:
	// 	return record(probeDefaultBlockTTL, ReasonForbidden)
	case status == http.StatusUnavailableForLegalReasons:
		return record(probeRegionalBlockTTL, "unavailable for legal reasons")
	case status == http.StatusMisdirectedRequest:
		return ignore("misdirected request")
	case status >= 300 && status < 400:
		if IsRegionUnavailableLocation(header.Get("Location")) {
			return record(probeRegionalBlockTTL, ReasonRegionUnavailable)
		}
		return ignore("redirect")
	case status == http.StatusMethodNotAllowed || status == http.StatusNotImplemented:
		return ignore("method not allowed")
	case status >= 500:
		if _, ok := parseRetryAfter(header.Get("Retry-After"), now); ok {
			return record(rateLimitTTL(header, now), "overloaded")
		}
		if isEdgeAnswer(body) {
			return record(probeTransientBlockTTL, ReasonEdgeError)
		}
		return record(probeTransientBlockTTL, ReasonOriginError)
	case status >= 200:
		return reachable("answered", status >= 200 && status < 300)
	default:
		return ignore("unknown status")
	}
}

// RegionEvidence reports whether a refusal may be pooled per region: an answer that blames
// the region, or a refusal only a cross region comparison can tell apart from an outage.
func RegionEvidence(reason string) bool {
	switch reason {
	case ReasonRegionUnavailable, ReasonForbidden, ReasonOriginError:
		return true
	}
	return false
}

func ClassifyProbeError(err error) Verdict {
	if err == nil {
		return ignore("no probe")
	}
	var hostnameErr x509.HostnameError
	if errors.As(err, &hostnameErr) {
		return record(probeDefaultBlockTTL, "certificate hostname mismatch")
	}
	var authorityErr x509.UnknownAuthorityError
	if errors.As(err, &authorityErr) {
		return record(probeDefaultBlockTTL, "unknown certificate authority")
	}
	if isTimeout(err) {
		return record(probeTransientBlockTTL, "probe timed out")
	}
	return ignore("probe failed")
}

// A cancelled probe means the group is shutting down, not that the node timed out.
func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds <= 0 {
			return 0, false
		}
		if seconds > int64(probeMaxBlockTTL/time.Second) {
			return probeMaxBlockTTL, true
		}
		return time.Duration(seconds) * time.Second, true
	}
	if t, err := http.ParseTime(value); err == nil && t.After(now) {
		return t.Sub(now), true
	}
	return 0, false
}

func rateLimitTTL(header http.Header, now time.Time) time.Duration {
	if d, ok := parseRetryAfter(header.Get("Retry-After"), now); ok {
		return d
	}
	if epoch, err := strconv.ParseInt(strings.TrimSpace(header.Get("X-Ratelimit-Reset")), 10, 64); err == nil && epoch > now.Unix() {
		seconds := epoch - now.Unix()
		if seconds > int64(probeMaxBlockTTL/time.Second) {
			return probeMaxBlockTTL
		}
		return time.Duration(seconds) * time.Second
	}
	return probeDefaultBlockTTL
}

// A CDN answers a broken origin with its own error page that every node gets: the refusal
// says nothing about a node or a region even though it is recorded as one.
func isEdgeAnswer(body []byte) bool {
	return bytes.Contains(body, []byte("cf-error-details")) ||
		bytes.Contains(body, []byte("cf-error-overview")) ||
		bytes.Contains(body, []byte("cf.errors.css"))
}

func isChallenge(header http.Header) bool {
	if strings.EqualFold(strings.TrimSpace(header.Get("Cf-Mitigated")), "challenge") {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(header.Get("X-Amzn-Waf-Action"))) {
	case "challenge", "captcha":
		return true
	}
	return false
}

func isRateLimited(header http.Header, now time.Time) bool {
	if strings.TrimSpace(header.Get("X-Ratelimit-Remaining")) == "0" {
		return true
	}
	_, ok := parseRetryAfter(header.Get("Retry-After"), now)
	return ok
}

func ignore(reason string) Verdict {
	return Verdict{Action: VerdictIgnore, Reason: reason}
}

func reachable(reason string, controlSuccess bool) Verdict {
	return Verdict{Action: VerdictReachable, Reason: reason, ControlSuccess: controlSuccess}
}

func record(ttl time.Duration, reason string) Verdict {
	if ttl < probeMinBlockTTL {
		ttl = probeMinBlockTTL
	}
	if ttl > probeMaxBlockTTL {
		ttl = probeMaxBlockTTL
	}
	return Verdict{Action: VerdictRecord, TTL: ttl, Reason: reason}
}

func (t *ProbeThrottle) ensureMaps() {
	if t.nodes == nil {
		t.nodes = make(map[probeNodeKey]*probeNodeState)
		t.targets = make(map[string]*probeWindow)
		t.hosts = make(map[string]*probeHostState)
	}
}

func (t *ProbeThrottle) AllowNode(target, node string, now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.ensureMaps()
	t.trim(now)

	key := probeNodeKey{target: target, node: node}
	state := t.nodes[key]
	if state != nil {
		interval := probeMinIntervalPerNode
		if !state.lastFailure.IsZero() && now.Sub(state.lastFailure) < probeRecentFailureWindow {
			interval = probeMinIntervalAfterFailure
		}
		if now.Sub(state.lastProbe) < interval {
			return false
		}
	}

	window := t.targets[target]
	if window == nil || now.Sub(window.start) >= time.Minute {
		window = &probeWindow{start: now}
		t.targets[target] = window
	}
	if window.count >= probePerTargetPerMinute {
		return false
	}

	if state == nil {
		state = &probeNodeState{}
		t.nodes[key] = state
	}
	state.lastProbe = now
	window.count++
	return true
}

// AllowHostRecord applies the same host backoff to both response probe paths.
func (t *ProbeThrottle) AllowHostRecord(host, node string, verdict Verdict, now time.Time) bool {
	if host == "" {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if verdict.Action == VerdictReachable {
		delete(t.hosts, host)
		return true
	}
	state := t.hosts[host]
	if state != nil && now.Before(state.until) {
		return false
	}
	switch verdict.Reason {
	case ReasonRegionUnavailable, ReasonForbidden, ReasonOriginError, "unknown certificate authority", "certificate hostname mismatch":
	default:
		return true
	}
	if node == "" {
		return true
	}

	t.ensureMaps()
	if state != nil && !state.until.IsZero() {
		if state.probation && now.Sub(state.updated) <= probeHostRefusalWindow {
			state.probation = false
			state.updated = now
			state.until = now.Add(probeHostBackoff)
			return false
		}
		delete(t.hosts, host)
		state = nil
	}
	if state == nil {
		if len(t.hosts) >= probeMaxEntries {
			for key, item := range t.hosts {
				if now.Sub(item.updated) > probeHostRefusalWindow {
					delete(t.hosts, key)
				}
			}
			if len(t.hosts) >= probeMaxEntries {
				return true
			}
		}
		state = &probeHostState{refusals: make(map[string]time.Time)}
		t.hosts[host] = state
	}
	state.updated = now
	state.refusals[node] = now
	for name, at := range state.refusals {
		if now.Sub(at) > probeHostRefusalWindow {
			delete(state.refusals, name)
		}
	}
	if len(state.refusals) < probeHostRefusalThreshold {
		return true
	}
	state.refusals = nil
	state.probation = true
	state.until = now.Add(probeHostBackoff)
	return false
}

// Blind reports whether probing for this host is paused.
func (t *ProbeThrottle) Blind(host string, now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	state := t.hosts[host]
	return state != nil && now.Before(state.until)
}

func (t *ProbeThrottle) NoteFailure(target, node string, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.ensureMaps()

	key := probeNodeKey{target: target, node: node}
	state := t.nodes[key]
	if state == nil {
		state = &probeNodeState{lastProbe: now}
		t.nodes[key] = state
	}
	state.lastFailure = now
}

func (t *ProbeThrottle) trim(now time.Time) {
	if len(t.nodes) > probeMaxEntries {
		for key, state := range t.nodes {
			if now.Sub(state.lastProbe) > probeRecentFailureWindow && now.Sub(state.lastFailure) > probeRecentFailureWindow {
				delete(t.nodes, key)
			}
		}
	}
	if len(t.targets) > probeMaxEntries {
		for target, window := range t.targets {
			if now.Sub(window.start) >= time.Minute {
				delete(t.targets, target)
			}
		}
	}
}

func AllowGlobalProbe(now time.Time) bool {
	globalProbeThrottle.mu.Lock()
	defer globalProbeThrottle.mu.Unlock()

	if globalProbeThrottle.lastRefill.IsZero() {
		globalProbeThrottle.tokens = probeGlobalBurst
		globalProbeThrottle.lastRefill = now
	}
	if elapsed := now.Sub(globalProbeThrottle.lastRefill); elapsed > 0 {
		globalProbeThrottle.tokens += elapsed.Minutes() * probeGlobalPerMinute
		if globalProbeThrottle.tokens > probeGlobalBurst {
			globalProbeThrottle.tokens = probeGlobalBurst
		}
		globalProbeThrottle.lastRefill = now
	}
	if globalProbeThrottle.tokens < 1 {
		return false
	}
	globalProbeThrottle.tokens--
	return true
}

func TryStartProbe() (func(), bool) {
	select {
	case probeInflight <- struct{}{}:
		return func() { <-probeInflight }, true
	default:
		return nil, false
	}
}

// A connection that downloaded almost nothing may have been answered with an error or limit page.
func ResponseProbeEligible(metadata *C.Metadata, downloadTotalMB float64, isUDP bool) bool {
	return !isUDP &&
		metadata.RoutingHost() != "" &&
		metadata.Type != C.INNER &&
		metadata.DstPort == 443 &&
		downloadTotalMB < responseProbeDownloadThresholdMB
}

// ProbeTarget keeps HTTPS identity and an explicitly selected dial IP separate.
type ProbeTarget struct {
	Authority string
	PinnedIP  netip.Addr
}

func ResponseTarget(metadata *C.Metadata) ProbeTarget {
	host := metadata.RoutingHost()
	target := ProbeTarget{Authority: host}
	if host != "" && metadata.DstPort != 0 && metadata.DstPort != 443 {
		target.Authority = net.JoinHostPort(host, strconv.Itoa(int(metadata.DstPort)))
	}
	if metadata.Host == "" && host != "" {
		target.PinnedIP = metadata.DstIP
	}
	return target
}

// Record preserves the pin for scheduled recovery probes. Host-only records
// have the same representation as before.
func (t ProbeTarget) Record() string {
	if t.PinnedIP.IsValid() {
		return t.Authority + "/" + t.PinnedIP.String()
	}
	return t.Authority
}

func ResponseTargetFromRecord(record string) ProbeTarget {
	authority, ip, _ := strings.Cut(record, "/")
	pinned, _ := netip.ParseAddr(ip)
	return ProbeTarget{Authority: authority, PinnedIP: pinned}
}

func (t ProbeTarget) Metadata() *C.Metadata {
	m := &C.Metadata{Host: t.Authority}
	if t.PinnedIP.IsValid() {
		host, port, err := net.SplitHostPort(t.Authority)
		if err == nil {
			m.Host = host
			n, _ := strconv.ParseUint(port, 10, 16)
			m.DstPort = uint16(n)
		} else {
			m.DstPort = 443
		}
		m.DstIP = t.PinnedIP
		m.DNSMode = C.DNSHosts
		return m.Pure()
	}
	return m
}

// API and CDN subdomains answer the root path with a 403 that says nothing about the node.
func ProbeURL(host string) string {
	return "https://" + host + probePath
}
