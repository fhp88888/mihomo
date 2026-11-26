package smart

import (
	"context"
	"encoding/json"
	"github.com/metacubex/bbolt"
	C "github.com/metacubex/mihomo/constant"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestExitInferenceNeedsIndependentFailuresAndForeignControl(t *testing.T) {
	w := NewExitWatcher(ExitWatcherOptions{})
	defer w.Close()
	now := time.Now()
	for node, info := range map[string]ExitInfo{
		"a": {Region: "US", Key: "same"}, "alias": {Region: "US", Key: "same"},
		"b": {Region: "US", Key: "other"}, "control": {Region: "JP", Key: "control"},
		"untried": {Region: "US", Key: "untried"},
	} {
		w.Store(node, info, now)
	}
	w.NoteSuccess("api.example", "control")
	w.Note("api.example", "a")
	w.Note("api.example", "alias")
	if w.Suspected("api.example", "untried") {
		t.Fatal("same IP aliases counted twice")
	}
	w.Note("api.example", "b")
	if !w.Suspected("api.example", "untried") {
		t.Fatal("independent exits and control did not confirm")
	}
	if w.Suspected("other.example", "untried") || w.Suspected("api.example", "control") {
		t.Fatal("inference escaped target/class")
	}
	w.Clear("api.example", "untried")
	if w.Suspected("api.example", "a") {
		t.Fatal("recovery did not clear inference")
	}

	var outage SuspectTracker
	outage.Note("down.example", "US", "a", now)
	outage.Note("down.example", "US", "b", now)
	if outage.Active() {
		t.Fatal("site outage without control condemned a class")
	}
	outage.NoteSuccess("down.example", "US", "c", now)
	if outage.Active() {
		t.Fatal("same-region control confirmed region restriction")
	}
	outage.NoteSuccess("down.example", "JP", "a", now)
	if outage.Active() {
		t.Fatal("same physical exit used as independent control")
	}
	if len(outage.NoteSuccess("down.example", "JP", "d", now)) != 1 {
		t.Fatal("late foreign control lost pending failures")
	}
}

func TestExitEvidenceWindowAndBoundedRecovery(t *testing.T) {
	var tracker SuspectTracker
	now := time.Now()
	tracker.NoteSuccess("api", "JP", "control", now)
	tracker.Note("api", "US", "a", now)
	if tracker.Note("api", "US", "b", now.Add(suspectConfirmWindow+time.Second)) {
		t.Fatal("expired failures/control confirmed suspicion")
	}
	tracker.NoteSuccess("api", "JP", "newcontrol", now.Add(suspectConfirmWindow+time.Second))
	raisedAt := now.Add(suspectConfirmWindow + 2*time.Second)
	if !tracker.Note("api", "US", "c", raisedAt) {
		t.Fatal("fresh evidence did not confirm")
	}
	try := func(owner string, at time.Time, fallback bool) bool {
		tracker.mu.Lock()
		defer tracker.mu.Unlock()
		state, allowed := tracker.trialLocked("api", "US", owner, at, time.Second, fallback)
		if allowed {
			tracker.claimTrialLocked("api", "US", state)
		}
		return allowed
	}
	if try("untried", raisedAt, false) {
		t.Fatal("active class was not deferred")
	}
	if !try("untried", raisedAt, true) || try("another", raisedAt, true) {
		t.Fatal("fallback not bounded to one owner")
	}
	expired := raisedAt.Add(probeRegionalBlockTTL + time.Second)
	if !try("recovery", expired, false) || try("other", expired, false) {
		t.Fatal("expired class did not admit exactly one recovery owner")
	}
	if !try("next", expired.Add(2*time.Second), false) {
		t.Fatal("lease failed to release")
	}
	tracker.Clear("api", "US")
	if !try("other", expired, false) {
		t.Fatal("clear retained recovery gate")
	}
}

func TestExitNodeStateSurvivesQueueAndRestart(t *testing.T) {
	store, path := newTestStore(t)
	defer closeTestStore(t, path)
	cfg := filepath.Base(path)
	store.UpdateNodeState("g", cfg, "a", func(s *NodeState) { s.BlockedUntil = 123; s.ThresholdGrade = 2 })
	w := NewExitWatcher(ExitWatcherOptions{Name: "g", Config: cfg, Store: store})
	defer w.Close()
	w.Store("a", ExitInfo{Region: "US", Key: "hash"}, time.Now())
	w.storeExitState("a", w.Info("a"))
	w.storeExitFailure("a", time.Now())
	raw, ok := store.NodeStateBytes("g", cfg, "a")
	var state NodeState
	if !ok || json.Unmarshal(raw, &state) != nil || state.BlockedUntil != 123 || state.ThresholdGrade != 2 || state.ExitKey != "hash" {
		t.Fatalf("queued update lost fields: %s", raw)
	}
	if err := store.FlushQueue(true); err != nil {
		t.Fatal(err)
	}
	reopened := &Store{} // a fresh store reads persisted data, not the latest-write cache
	restart := NewExitWatcher(ExitWatcherOptions{Name: "g", Config: cfg, Store: reopened})
	defer restart.Close()
	restart.EnsureLoaded("a")
	if restart.Info("a").Key != "hash" || restart.Due("a", exitRegionTTL, exitProbeRetryGap, time.Now()) {
		t.Fatal("restart lost fresh exit or retry gap")
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.UpdateNodeState("g", cfg, "a", func(s *NodeState) { s.ThresholdGrade++ })
		}()
	}
	wg.Wait()
	raw, _ = store.NodeStateBytes("g", cfg, "a")
	json.Unmarshal(raw, &state)
	if state.ThresholdGrade != 22 || state.ExitKey != "hash" {
		t.Fatal("concurrent updates lost state")
	}
}

func TestExitNodeStateVisibleWhileFlushIsInFlight(t *testing.T) {
	store, path := newTestStore(t)
	defer closeTestStore(t, path)
	cfg := filepath.Base(path)
	store.UpdateNodeState("g", cfg, "a", func(s *NodeState) { s.ThresholdGrade = 0 })
	if err := store.FlushQueue(true); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	writerDone := make(chan error, 1)
	go func() { writerDone <- db.Update(func(_ *bbolt.Tx) error { close(started); <-release; return nil }) }()
	<-started
	store.UpdateNodeState("g", cfg, "a", func(s *NodeState) { s.ThresholdGrade++ })
	flushed := make(chan error, 1)
	go func() { flushed <- store.FlushQueue(true) }()
	deadline := time.Now().Add(time.Second)
	for len(globalOperationQueue.Load()) != 0 {
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("flush did not drain queue")
		}
		time.Sleep(time.Millisecond)
	}
	store.UpdateNodeState("g", cfg, "a", func(s *NodeState) { s.ThresholdGrade++ })
	close(release)
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
	raw, _ := store.NodeStateBytes("g", cfg, "a")
	var state NodeState
	json.Unmarshal(raw, &state)
	if state.ThresholdGrade != 2 {
		t.Fatalf("in-flight flush hid queued state: grade %d", state.ThresholdGrade)
	}
}

func TestExitHeldEvidenceKeepsLatestOutcome(t *testing.T) {
	var state ExitState
	state.WithholdSuccess("api", "a")
	state.Withhold("api", "a")
	if len(state.ReleaseSuccess("a")) != 0 || len(state.Release("a")) != 1 {
		t.Fatal("older success survived a newer refusal")
	}
	state.Withhold("api", "a")
	state.WithholdSuccess("api", "a")
	if len(state.Release("a")) != 0 || len(state.ReleaseSuccess("a")) != 1 {
		t.Fatal("older refusal survived recovery")
	}
}

func TestExitStateClearDoesNotResurrectMemoizedData(t *testing.T) {
	store, path := newTestStore(t)
	defer closeTestStore(t, path)
	cfg := filepath.Base(path)
	store.UpdateNodeState("g", cfg, "a", func(s *NodeState) { s.ExitRegion = "US" })
	if err := store.FlushByGroup("g", cfg); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.NodeStateBytes("g", cfg, "a"); ok {
		t.Fatal("cleared node state resurrected from memory")
	}
}

type traceTestNode struct {
	C.Proxy
	name string
}

func (p traceTestNode) Name() string { return p.name }

func (p traceTestNode) TargetExitProbe(context.Context, string) (*ExitProbeResult, error) {
	return &ExitProbeResult{Region: "JP", Key: p.name}, nil
}

func TestTargetExitEvidenceFallsBackWhenProbeSlotsAreFull(t *testing.T) {
	for i := 0; i < exitProbeMaxInflight; i++ {
		release, ok := TryStartExitProbe()
		if !ok {
			t.Fatal("probe slot unavailable before test")
		}
		defer release()
	}
	w := NewExitWatcher(ExitWatcherOptions{})
	defer w.Close()

	const host = "restricted.example"
	now := time.Now()
	w.Store("a", ExitInfo{Region: "JP", Key: "a"}, now)
	w.Store("b", ExitInfo{Region: "JP", Key: "b"}, now)
	w.Store("control", ExitInfo{Region: "US", Key: "control"}, now)
	w.Note(host, "a")
	w.Note(host, "b")

	w.ObserveTarget(context.Background(), traceTestNode{name: "control"}, host, host, true)
	if !w.Suspected(host, "a") {
		t.Fatal("budget exhaustion dropped the control instead of using its known exit")
	}
}

func TestExitBackfillOnlyRunsForTheSuspectedHost(t *testing.T) {
	w := NewExitWatcher(ExitWatcherOptions{})
	defer w.Close()

	const host = "restricted.example"
	now := time.Now()
	w.Store("a", ExitInfo{Region: "JP", Key: "a"}, now)
	w.Store("b", ExitInfo{Region: "JP", Key: "b"}, now)
	w.Store("control", ExitInfo{Region: "US", Key: "control"}, now)
	w.NoteSuccess(host, "control")
	w.Note(host, "a")
	w.Note(host, "b")
	if !w.Active() {
		t.Fatal("test needs an active suspicion")
	}
	w.Backfill(context.Background(), "unrelated.example", []C.Proxy{traceTestNode{name: "new"}})
	w.targetMu.Lock()
	defer w.targetMu.Unlock()
	if _, tracked := w.targetTrace["unrelated.example"]; tracked {
		t.Fatal("another site's suspicion triggered backfill")
	}
}
