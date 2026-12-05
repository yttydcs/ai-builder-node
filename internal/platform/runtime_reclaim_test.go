package platform

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func reclaimRuntime(t *testing.T, capacity int) (*Runtime, Command) {
	t.Helper()
	cwd := t.TempDir()
	profile := corePeer(t, "acp-peer")
	r, err := NewRuntime(Config{ControllerURL: "https://controller.test", Name: "reclaim-test", Roots: []string{cwd}, Capacity: capacity, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.ctx = context.Background()
	t.Cleanup(func() { r.shutdown(); _ = r.store.Close() })
	if err := r.store.Enroll("machine-test", "test-token"); err != nil {
		t.Fatal(err)
	}
	return r, Command{SessionID: "session-test", Type: "open", Payload: map[string]any{"harnessId": profile.ID, "cwd": cwd}}
}

type reclaimAdapter struct {
	Adapter
	closes       int
	closeErr     error
	closeStarted chan struct{}
	releaseClose <-chan struct{}
}

func (a *reclaimAdapter) Close() error {
	a.closes++
	if a.closeStarted != nil {
		close(a.closeStarted)
		<-a.releaseClose
	}
	return a.closeErr
}

func addReclaimSession(t *testing.T, r *Runtime, id string, lastActive time.Time) *ownedSession {
	t.Helper()
	ctx, cancel := context.WithCancel(r.ctx)
	s := &ownedSession{adapter: &reclaimAdapter{}, ctx: ctx, cancel: cancel, ready: true, caps: Capabilities{Resume: true}, nativeSessionID: "native-" + id, lastActive: lastActive}
	r.sessions[id] = s
	if err := r.store.SetActive(id, true); err != nil {
		t.Fatal(err)
	}
	return s
}

func sessionStatusEvents(t *testing.T, r *Runtime, id string) []Event {
	t.Helper()
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	var events []Event
	for _, outgoing := range r.store.data.Outbox {
		if !strings.HasSuffix(outgoing.Path, "/sessions/"+id+"/events") {
			continue
		}
		var body struct{ Events []Event }
		if err := json.Unmarshal(outgoing.Body, &body); err != nil {
			t.Fatal(err)
		}
		for _, event := range body.Events {
			if event.Type == "status" {
				events = append(events, event)
			}
		}
	}
	return events
}

func assertHibernated(t *testing.T, r *Runtime, id string, s *ownedSession) {
	t.Helper()
	if r.sessions[id] != nil || !s.closed || s.ctx.Err() == nil {
		t.Fatalf("session %s was not removed and canceled", id)
	}
	r.store.mu.Lock()
	active := r.store.data.ActiveSessions[id]
	r.store.mu.Unlock()
	if active {
		t.Fatalf("session %s retained active recovery metadata", id)
	}
	events := sessionStatusEvents(t, r, id)
	if len(events) == 0 || stringValue(events[len(events)-1].Data, "status") != "idle" || !boolValue(events[len(events)-1].Data, "hibernated") {
		t.Fatalf("session %s missing hibernation event: %+v", id, events)
	}
	for _, event := range events {
		if stringValue(event.Data, "status") == "closed" {
			t.Fatal("hibernation reported closed")
		}
	}
}

func TestReclaimAndReopenSameSession(t *testing.T) {
	r, open := reclaimRuntime(t, 1)
	if err := r.execute(open); err != nil {
		t.Fatal(err)
	}
	old := r.sessions[open.SessionID]
	if old.nativeSessionID == "" || time.Since(old.lastActive) > time.Second {
		t.Fatal("open did not record native identity and activity")
	}
	reclaim := Command{SessionID: open.SessionID, Type: "reclaim", Payload: map[string]any{}}
	if err := r.execute(reclaim); err != nil {
		t.Fatal(err)
	}
	assertHibernated(t, r, open.SessionID, old)
	select {
	case <-old.adapter.(*ACP).wire.Done():
	default:
		t.Fatal("reclaim returned before process exit")
	}
	eventCount := len(sessionStatusEvents(t, r, open.SessionID))
	if err := r.execute(reclaim); err != nil || len(sessionStatusEvents(t, r, open.SessionID)) != eventCount {
		t.Fatalf("repeated reclaim was not idempotent: %v", err)
	}
	open.Payload["resumeSessionId"] = old.nativeSessionID
	if err := r.execute(open); err != nil {
		t.Fatal(err)
	}
	s := r.sessions[open.SessionID]
	if s == old || !s.ready || s.closed || s.ctx.Err() != nil || s.nativeSessionID != old.nativeSessionID {
		t.Fatal("resume did not bind a fresh owned session")
	}
	s.lastActive = time.Now().Add(-time.Hour)
	started := time.Now()
	future, err := r.beginPrompt(Command{SessionID: open.SessionID, Payload: map[string]any{"text": "wait"}})
	if err != nil {
		t.Fatal(err)
	}
	if !s.busy || s.lastActive.Before(started) {
		t.Fatal("prompt start did not update activity")
	}
	if err := r.execute(reclaim); err == nil || s.closed {
		t.Fatal("reclaim killed a running prompt")
	}
	r.mu.Lock()
	s.lastActive = time.Now().Add(-time.Hour)
	r.mu.Unlock()
	if err := r.execute(Command{SessionID: open.SessionID, Type: "interrupt"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-future:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("prompt did not finish")
	}
	if s.busy || s.lastActive.Before(started) {
		t.Fatal("prompt finish did not update activity")
	}
}

func TestReclaimRejectsOpeningAndInvalidPayload(t *testing.T) {
	r, _ := reclaimRuntime(t, 1)
	s := addReclaimSession(t, r, "opening", time.Now())
	s.ready = false
	if err := r.execute(Command{SessionID: "opening", Type: "reclaim"}); err == nil || !strings.Contains(err.Error(), "idle") || s.closed {
		t.Fatalf("opening session was reclaimed: %v", err)
	}
	if err := r.execute(Command{SessionID: "missing", Type: "reclaim", Payload: map[string]any{"force": true}}); err == nil {
		t.Fatal("invalid reclaim payload accepted")
	}
	if err := r.execute(Command{SessionID: "missing", Type: "reclaim"}); err != nil {
		t.Fatal(err)
	}
}

func TestOpenWaitsForIdleReclaimCleanup(t *testing.T) {
	r, open := reclaimRuntime(t, 1)
	r.cfg.IdleSessionTimeoutSeconds = 1
	s := addReclaimSession(t, r, open.SessionID, time.Now().Add(-time.Minute))
	adapter := s.adapter.(*reclaimAdapter)
	adapter.closeStarted = make(chan struct{})
	release := make(chan struct{})
	adapter.releaseClose = release
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	reclaimed := make(chan error, 1)
	go func() { reclaimed <- r.reclaimIdleSessions(time.Now()) }()
	select {
	case <-adapter.closeStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("idle reclaim did not start")
	}
	opened := make(chan error, 1)
	go func() { opened <- r.execute(open) }()
	select {
	case err := <-opened:
		t.Fatalf("open finished before old session cleanup: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-reclaimed; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-opened:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("open did not finish after reclaim")
	}
	if r.sessions[open.SessionID] == s || !r.store.data.ActiveSessions[open.SessionID] {
		t.Fatal("old cleanup overwrote the new session binding or active metadata")
	}
	events := sessionStatusEvents(t, r, open.SessionID)
	if len(events) != 2 || !boolValue(events[0].Data, "hibernated") || boolValue(events[1].Data, "hibernated") {
		t.Fatalf("open and hibernation status events were reordered: %+v", events)
	}
}

func TestOpenReclaimsLeastRecentlyActiveIdleSession(t *testing.T) {
	r, open := reclaimRuntime(t, 4)
	now := time.Now()
	busy := addReclaimSession(t, r, "busy", now.Add(-4*time.Hour))
	busy.busy = true
	opening := addReclaimSession(t, r, "opening", now.Add(-3*time.Hour))
	opening.ready = false
	oldest := addReclaimSession(t, r, "oldest", now.Add(-2*time.Hour))
	newer := addReclaimSession(t, r, "newer", now.Add(-time.Hour))
	if err := r.execute(open); err != nil {
		t.Fatal(err)
	}
	assertHibernated(t, r, "oldest", oldest)
	if oldest.adapter.(*reclaimAdapter).closes != 1 || busy.closed || opening.closed || newer.closed || len(r.sessions) != 4 {
		t.Fatal("LRU did not close exactly the oldest eligible session")
	}
	r.mu.Lock()
	newer.busy = true
	r.sessions[open.SessionID].busy = true
	r.mu.Unlock()
	open.SessionID = "another"
	if err := r.execute(open); err == nil || err.Error() != "Node session capacity is full" {
		t.Fatalf("full busy/opening capacity should reject open: %v", err)
	}
	if len(r.sessions) != 4 || busy.closed || opening.closed || newer.closed {
		t.Fatal("capacity rejection disturbed existing sessions")
	}
}

func TestOpenIgnoresEvictedAdapterCloseError(t *testing.T) {
	r, open := reclaimRuntime(t, 1)
	evicted := addReclaimSession(t, r, "evicted", time.Now().Add(-time.Hour))
	evicted.adapter.(*reclaimAdapter).closeErr = errors.New("exit status 1")
	if err := r.execute(open); err != nil {
		t.Fatalf("evicted adapter close error failed open: %v", err)
	}
	assertHibernated(t, r, "evicted", evicted)
	if s := r.sessions[open.SessionID]; s == nil || !s.ready || !r.store.data.ActiveSessions[open.SessionID] {
		t.Fatal("new session was not opened and persisted")
	}
	select {
	case err := <-r.fatal:
		t.Fatalf("evicted adapter close error triggered fatal shutdown: %v", err)
	default:
	}
}

func TestIdleSessionTimeoutReclaimsOnlyResumableIdleSessions(t *testing.T) {
	r, _ := reclaimRuntime(t, 8)
	r.cfg.IdleSessionTimeoutSeconds = 60
	now := time.Now()
	for _, id := range []string{"expired", "busy", "opening", "closed", "no-resume", "no-native", "recent"} {
		addReclaimSession(t, r, id, now.Add(-time.Minute))
	}
	r.sessions["busy"].busy = true
	r.sessions["opening"].ready = false
	r.sessions["closed"].closed = true
	r.sessions["no-resume"].caps.Resume = false
	r.sessions["no-native"].nativeSessionID = ""
	r.sessions["recent"].lastActive = now.Add(-59 * time.Second)
	expired := r.sessions["expired"]
	r.cfg.IdleSessionTimeoutSeconds = -1
	if err := r.reclaimIdleSessions(now); err != nil || expired.closed {
		t.Fatalf("disabled timeout reclaimed a session: %v", err)
	}
	r.cfg.IdleSessionTimeoutSeconds = 60
	if err := r.reclaimIdleSessions(now); err != nil {
		t.Fatal(err)
	}
	assertHibernated(t, r, "expired", expired)
	if len(r.sessions) != 6 {
		t.Fatal("timeout removed an ineligible session")
	}
	for id, s := range r.sessions {
		if s.adapter.(*reclaimAdapter).closes != 0 {
			t.Fatalf("timeout closed ineligible session %s", id)
		}
	}
	if err := r.reclaimIdleSessions(now); err != nil || expired.adapter.(*reclaimAdapter).closes != 1 {
		t.Fatalf("repeated scan closed the expired session again: %v", err)
	}
}

func TestSessionCleanupPersistsEvenWhenAdapterCloseFails(t *testing.T) {
	for _, kind := range []string{"reclaim", "close"} {
		t.Run(kind, func(t *testing.T) {
			r, _ := reclaimRuntime(t, 1)
			s := addReclaimSession(t, r, "cleanup", time.Now())
			closeErr := errors.New("close failed")
			s.adapter.(*reclaimAdapter).closeErr = closeErr
			if err := r.execute(Command{SessionID: "cleanup", Type: kind}); !errors.Is(err, closeErr) {
				t.Fatalf("close error lost: %v", err)
			}
			if r.store.data.ActiveSessions["cleanup"] || r.sessions["cleanup"] != nil || s.ctx.Err() == nil {
				t.Fatal("close error skipped session cleanup")
			}
		})
	}
}

func TestIdleSessionTimeoutConfig(t *testing.T) {
	for _, seconds := range []int{-10, -1, 0, 1, 86400, 86401} {
		cfg := Config{ControllerURL: "https://controller.test", Name: "timeout-test", Roots: []string{t.TempDir()}, Capacity: 1, DisableAutoDiscovery: true, IdleSessionTimeoutSeconds: seconds}
		err := cfg.Validate()
		if seconds > 86400 {
			if err == nil || !strings.Contains(err.Error(), "idleSessionTimeoutSeconds") {
				t.Fatalf("invalid timeout accepted: %d %v", seconds, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		want := seconds
		if want == 0 {
			want = 900
		}
		if cfg.IdleSessionTimeoutSeconds != want {
			t.Fatalf("timeout %d resolved to %d, want %d", seconds, cfg.IdleSessionTimeoutSeconds, want)
		}
	}
}
