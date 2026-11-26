package smart

import (
	"testing"
	"time"
)

func TestDomainAvoidanceRequiresTwoMatchedControls(t *testing.T) {
	now := time.Now()
	var a DomainAvoidance
	a.Observe("img.api.example.com", "A", false, now)
	a.Observe("cdn.api.example.com", "A", false, now)
	a.Observe("img.api.example.com", "B", true, now)
	a.Observe("cdn.api.example.com", "C", true, now)
	if a.Suppressed("cdn.api.example.com", "A", now) {
		t.Fatal("different controls did not establish a paired comparison")
	}
	a.Observe("cdn.api.example.com", "B", true, now)
	for _, target := range []string{"api.example.com", "sub.api.example.com"} {
		if !a.Suppressed(target, "A", now) || a.Suppressed(target, "B", now) {
			t.Fatalf("unexpected proxy scope at %s", target)
		}
	}
	for _, target := range []string{"example.com", "www.example.com", "other.net"} {
		if a.Suppressed(target, "A", now) {
			t.Fatalf("evidence escaped the closest common ancestor to %s", target)
		}
	}
	if !a.Admit(nil, "sub.api.example.com", "A", now, time.Second, true, true) ||
		a.Admit(nil, "alt.api.example.com", "A", now, time.Second, true, true) {
		t.Fatal("fallback lease was not shared by the blocked subtree")
	}
	recovery := now.Add(time.Second)
	a.Observe("sub.api.example.com", "A", true, recovery)
	if a.Suppressed("sub.api.example.com", "A", recovery) ||
		!a.Suppressed("alt.api.example.com", "A", recovery) {
		t.Fatal("exact-host recovery changed the scope of the block")
	}
	if a.Suppressed("alt.api.example.com", "A", now.Add(probeRegionalBlockTTL)) {
		t.Fatal("expired block still suppressed traffic")
	}
}

func TestDomainAvoidanceKeepsFullHostnames(t *testing.T) {
	now := time.Now()
	var a DomainAvoidance
	a.Observe("one.load.api.example.com", "A", false, now)
	a.Observe("two.load.api.example.com", "A", false, now)
	a.Observe("one.load.api.example.com", "B", true, now)
	a.Observe("two.load.api.example.com", "B", true, now)
	if !a.Suppressed("three.load.api.example.com", "A", now) || a.Suppressed("api.example.com", "A", now) {
		t.Fatal("deep host evidence was collapsed to the routing bucket")
	}
}

func TestCombinedTrialPredictsWithoutClaimAndRejectsAtomically(t *testing.T) {
	now := time.Now()
	var a DomainAvoidance
	w := NewExitWatcher(ExitWatcherOptions{})
	defer w.Close()
	for _, p := range []string{"A", "B"} {
		w.Store(p, ExitInfo{Region: "US", Key: p}, now)
	}
	w.Store("C", ExitInfo{Region: "JP", Key: "C"}, now)
	w.NoteSuccess("app.example.com", "C")
	w.Note("app.example.com", "A")
	w.Note("app.example.com", "B")
	for _, host := range []string{"img.example.com", "api.example.com"} {
		a.Observe(host, "A", false, now)
		a.Observe(host, "C", true, now)
	}
	now = time.Now()
	if !a.Admit(w, "alt.example.com", "A", now, time.Second, true, true) {
		t.Fatal("could not occupy the subtree lease")
	}
	if a.Admit(w, "app.example.com", "A", now, time.Second, true, true) {
		t.Fatal("overlapping subtree lease admitted")
	}
	if !a.Admit(w, "app.example.com", "B", now, time.Second, true, false) {
		t.Fatal("A's rejection occupied the regional lease")
	}
	if state := w.regions.halfOpen["app.example.com"]["US"]; state.owner != "" {
		t.Fatalf("read-only admission claimed the regional lease: %+v", state)
	}
	if !a.Admit(w, "app.example.com", "B", now, time.Second, true, true) {
		t.Fatal("a valid fallback could not reserve both gates")
	}
	if a.Admit(w, "app.example.com", "A", now, time.Second, true, true) {
		t.Fatal("another healthy node shared the regional lease")
	}
}
