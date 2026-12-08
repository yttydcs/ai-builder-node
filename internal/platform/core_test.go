package platform

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func corePeer(t *testing.T, mode string) HarnessConfig {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return HarnessConfig{ID: "peer", Name: "Explicit test peer", Protocol: "acp", Command: exe, Args: []string{"-test.run=^TestCoreProtocolPeer$", "--", mode}}
}
func TestCoreProtocolPeer(t *testing.T) {
	mode := os.Args[len(os.Args)-1]
	if mode != "acp-peer" && mode != "unread-peer" {
		return
	}
	if mode == "unread-peer" {
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	scan := bufio.NewScanner(os.Stdin)
	scan.Buffer(make([]byte, 65536), 1<<20)
	enc := json.NewEncoder(os.Stdout)
	var prompt any
	const sid = "native-acp-history"
	write := func(v any) { _ = enc.Encode(v) }
	reply := func(id, result any) { write(map[string]any{"jsonrpc": "2.0", "id": id, "result": result}) }
	delta := func(text string) {
		write(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": sid, "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": text}}}})
	}
	for scan.Scan() {
		var m map[string]any
		if json.Unmarshal(scan.Bytes(), &m) != nil {
			os.Exit(3)
		}
		p := objectValue(m, "params")
		switch stringValue(m, "method") {
		case "initialize":
			caps := objectValue(p, "clientCapabilities")
			fs := objectValue(caps, "fs")
			if boolValue(caps, "terminal") || boolValue(fs, "readTextFile") || boolValue(fs, "writeTextFile") {
				os.Exit(4)
			}
			reply(m["id"], map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"loadSession": true}})
		case "session/new":
			reply(m["id"], map[string]any{"sessionId": sid})
		case "session/load":
			delta("replayed before load response")
			reply(m["id"], map[string]any{})
		case "session/prompt":
			prompt = m["id"]
			blocks, _ := p["prompt"].([]any)
			text := ""
			if len(blocks) > 0 {
				b, _ := blocks[0].(map[string]any)
				text = stringValue(b, "text")
			}
			if text == "permission" {
				write(map[string]any{"jsonrpc": "2.0", "id": "permission:1", "method": "session/request_permission", "params": map[string]any{"sessionId": sid, "toolCall": map[string]any{"toolCallId": "tool/read:file", "rawInput": map[string]any{"path": "README.md"}}, "options": []any{map[string]any{"optionId": "allow:once", "name": "Allow once", "kind": "allow_once"}, map[string]any{"optionId": "reject:once", "name": "Reject", "kind": "reject_once"}}}})
			} else if text != "wait" {
				delta("你好 " + text)
				reply(prompt, map[string]any{"stopReason": "end_turn"})
				prompt = nil
			}
		case "session/cancel":
			if prompt != nil {
				reply(prompt, map[string]any{"stopReason": "cancelled"})
				prompt = nil
			}
		case "":
			if m["id"] == "permission:1" && prompt != nil {
				if stringValue(objectValue(objectValue(m, "result"), "outcome"), "optionId") != "allow:once" {
					os.Exit(5)
				}
				delta("permission answered")
				reply(prompt, map[string]any{"stopReason": "end_turn"})
				prompt = nil
			}
		default:
			write(map[string]any{"jsonrpc": "2.0", "id": m["id"], "error": map[string]any{"code": -32601, "message": "unsupported test method"}})
		}
	}
	os.Exit(0)
}
func TestACPProcessHandshakePromptPermissionCancelAndLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	events := make(chan Event, 100)
	emit := func(k, text string, d map[string]any) error {
		events <- Event{Type: k, Text: text, Data: d}
		return nil
	}
	a, err := NewACP(corePeer(t, "acp-peer"), t.TempDir(), emit)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	id, caps, err := a.Open(ctx, "")
	if err != nil || id != "native-acp-history" || !caps.Resume || caps.Steer {
		t.Fatalf("open %q %+v %v", id, caps, err)
	}
	if err := a.Prompt(ctx, "Unicode"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- a.Prompt(ctx, "permission") }()
	var request, offeredOption string
	for request == "" {
		select {
		case e := <-events:
			if e.Type == "permission_request" {
				request = stringValue(e.Data, "requestId")
				choices, _ := e.Data["options"].([]any)
				if len(choices) == 0 {
					t.Fatal("permission options were not offered")
				}
				choice, _ := choices[0].(map[string]any)
				offeredOption = stringValue(choice, "id")
				if !safeID.MatchString(request) || !safeID.MatchString(offeredOption) {
					t.Fatal("native opaque IDs leaked into constrained platform identities")
				}
				if stringValue(e.Data, "title") == "" || stringValue(objectValue(e.Data, "details"), "toolCallId") != "tool/read:file" {
					t.Fatal("optional native title/details were not handled")
				}
			}
		case <-ctx.Done():
			t.Fatal("permission not streamed")
		}
	}
	if err := a.Permission(ctx, request, "not-offered"); err == nil {
		t.Fatal("invalid permission option accepted")
	}
	if err := a.Permission(ctx, request, offeredOption); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	go func() { done <- a.Prompt(ctx, "permission") }()
	request = ""
	for request == "" {
		select {
		case e := <-events:
			if e.Type == "permission_request" {
				request = stringValue(e.Data, "requestId")
			}
		case <-ctx.Done():
			t.Fatal("second permission not streamed")
		}
	}
	if err := a.Interrupt(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("cancel blocked behind pending permission")
	}
	if err := a.Prompt(ctx, "after cancel"); err != nil {
		t.Fatal(err)
	}
	loaded, err := NewACP(corePeer(t, "acp-peer"), t.TempDir(), emit)
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	native, _, err := loaded.Open(ctx, id)
	if err != nil || native != id {
		t.Fatalf("load empty response rejected: %q %v", native, err)
	}
	found := false
	for len(events) > 0 {
		if e := <-events; e.Text == "replayed before load response" {
			found = true
		}
	}
	if !found {
		t.Fatal("pre-response history not delivered")
	}
}
func TestWireWriteDeadlineAndCloseCannotBlock(t *testing.T) {
	w, err := StartWire(corePeer(t, "unread-peer"), t.TempDir(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err = w.Call(ctx, "large", map[string]any{"text": strings.Repeat("x", 700000)})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected bounded write deadline: %v", err)
	}
	if time.Since(started) > 5*time.Second {
		t.Fatal("blocked protocol write exceeded deadline")
	}
	closed := make(chan struct{})
	go func() { _ = w.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(4 * time.Second):
		t.Fatal("close deadlocked behind write mutex")
	}
}
func TestConfigLimitsAndCanonicalRoots(t *testing.T) {
	root := t.TempDir()
	c := Config{ControllerURL: "http://127.0.0.1:24000", Name: "node", Roots: []string{root}, Capacity: 2, Harnesses: []HarnessConfig{corePeer(t, "acp-peer")}}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	if _, err := AllowedDirectory(c.Roots, outside); err == nil {
		t.Fatal("outside cwd accepted")
	}
	if _, err := AllowedDirectory(c.Roots, root); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "escape")
	if err := os.Symlink(outside, link); err == nil {
		if _, err := AllowedDirectory(c.Roots, link); err == nil {
			t.Fatal("symlink escape accepted")
		}
	}
	path := filepath.Join(t.TempDir(), "config.json")
	raw, _ := json.Marshal(c)
	raw = append(raw, []byte(strings.Repeat(" ", 1<<20))...)
	raw = append(raw, 'x')
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil {
		t.Fatal("oversized config accepted")
	}
	if _, err := NewRuntime(c, filepath.Join(root, "not-created", "state.json")); err == nil {
		t.Fatal("state under workspace root accepted")
	}
}
func TestDurableCommandRecoveryOutboxAndBinding(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private", "state.json")
	s, err := OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Enroll("machine-1", "test-token-never-logged"); err != nil {
		t.Fatal(err)
	}
	c := Command{ID: "command-1", MachineID: "machine-1", SessionID: "session-1", Type: "message"}
	fresh, err := s.Begin(c, strings.Repeat("a", 64))
	if !fresh || err != nil {
		t.Fatal(fresh, err)
	}
	if _, err := OpenStore(path, "https://controller.test"); err == nil {
		t.Fatal("two Nodes acquired one private state file")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	fresh, err = recovered.Begin(c, strings.Repeat("a", 64))
	if fresh || err != nil {
		t.Fatal("uncertain command re-executed", err)
	}
	defer recovered.Close()
	item, ok := recovered.First()
	if !ok || !strings.Contains(string(item.Body), "unknown") {
		t.Fatal("uncertain result not retained")
	}
	if err := recovered.Acknowledge(); err != nil {
		t.Fatal(err)
	}
	fresh, err = recovered.Begin(c, strings.Repeat("a", 64))
	if fresh || err != nil {
		t.Fatal("duplicate outcome lost")
	}
	if _, err := recovered.Begin(c, strings.Repeat("b", 64)); err == nil {
		t.Fatal("same id different command accepted")
	}
	if _, err := OpenStore(path, "https://foreign.test"); err == nil {
		t.Fatal("foreign controller state accepted")
	}
}
func TestEventQueueConcurrentWritersPreserveCount(t *testing.T) {
	s, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := s.Queue("/test", map[string]any{"n": i}); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	s.mu.Lock()
	count := len(s.data.Outbox)
	s.mu.Unlock()
	if count != 8 {
		t.Fatal(fmt.Sprintf("outbox count %d", count))
	}
}

func TestRuntimeSessionFIFOIncludesNativeSubmissionBarrier(t *testing.T) {
	root := t.TempDir()
	cfg := Config{ControllerURL: "http://127.0.0.1:24000", Name: "queue-test", Roots: []string{root}, Capacity: 2, Harnesses: []HarnessConfig{corePeer(t, "acp-peer")}}
	r, err := NewRuntime(cfg, filepath.Join(t.TempDir(), "private", "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	r.ctx = ctx
	defer func() { cancel(); r.shutdown(); r.wg.Wait(); _ = r.store.Close() }()
	if err := r.store.Enroll("machine-fifo", "test-node-token"); err != nil {
		t.Fatal(err)
	}
	commands := []Command{
		{ID: "open-first", MachineID: "machine-fifo", SessionID: "session-fifo", Type: "open", Payload: map[string]any{"harnessId": "peer", "cwd": root, "title": "FIFO test"}},
		{ID: "prompt-immediate", MachineID: "machine-fifo", SessionID: "session-fifo", Type: "message", Payload: map[string]any{"text": "wait"}},
		{ID: "reject-second", MachineID: "machine-fifo", SessionID: "session-fifo", Type: "message", Payload: map[string]any{"text": "must not replace first"}},
		{ID: "interrupt-immediate", MachineID: "machine-fifo", SessionID: "session-fifo", Type: "interrupt", Payload: map[string]any{}},
		{ID: "open-second", MachineID: "machine-fifo", SessionID: "session-open-close", Type: "open", Payload: map[string]any{"harnessId": "peer", "cwd": root, "title": "Immediate close"}},
		{ID: "close-second", MachineID: "machine-fifo", SessionID: "session-open-close", Type: "close", Payload: map[string]any{}},
	}
	for _, c := range commands {
		if err := r.dispatch(c); err != nil {
			t.Fatal(err)
		}
	}
	for {
		complete := true
		r.store.mu.Lock()
		for _, c := range commands {
			record := r.store.data.Commands[c.ID]
			if !record.Complete {
				complete = false
			}
			if record.Complete && c.ID != "reject-second" && !boolValue(record.Result, "ok") {
				t.Errorf("%s failed: %v", c.ID, record.Result)
			}
			if record.Complete && c.ID == "reject-second" && boolValue(record.Result, "ok") {
				t.Error("running prompt was replaced")
			}
		}
		r.store.mu.Unlock()
		if complete {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("same-batch prompt/interrupt/close did not complete")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := r.execute(Command{SessionID: "session-fifo", Type: "close", Payload: map[string]any{}}); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	remaining := len(r.sessions)
	r.mu.Unlock()
	if remaining != 0 {
		t.Fatal("close raced ahead of open and left an owned process")
	}
}

func TestCorruptStateIsRejectedWithoutOverwriting(t *testing.T) {
	valid := diskState{Version: 1, ControllerURL: "https://controller.test", Commands: map[string]CommandRecord{}, Outbox: []Outgoing{}, ActiveSessions: map[string]bool{}, Profiles: map[string]SavedCapabilities{}}
	raw, _ := json.Marshal(valid)
	var unknown map[string]any
	_ = json.Unmarshal(raw, &unknown)
	unknown["legacyTasks"] = []any{}
	unknownRaw, _ := json.Marshal(unknown)
	for name, data := range map[string][]byte{"missing": []byte(`{"version":1,"controllerUrl":"https://controller.test"}`), "null": []byte(`null`), "unknown": unknownRaw, "multiple": append(append([]byte{}, raw...), []byte(` {}`)...)} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := protectPrivateFile(path); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenStore(path, "https://controller.test"); err == nil {
				t.Fatal("invalid state accepted")
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(after) != string(data) {
				t.Fatal("invalid state was overwritten")
			}
		})
	}
}
func TestNegotiatedResumeSurvivesRestartWithProfileBinding(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	s, err := OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Enroll("machine-test", "test-token"); err != nil {
		t.Fatal(err)
	}
	profile := HarnessConfig{ID: "acp", Name: "ACP", Protocol: "acp", Command: "test-executable", Args: []string{}}
	hash := profileFingerprint(profile)
	caps := Capabilities{Prompt: true, Interrupt: true, Permissions: true, Resume: true}
	if err = s.SaveCapabilities(profile.ID, hash, caps); err != nil {
		t.Fatal(err)
	}
	if err = s.SetActive("session-old", true); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	got, ok := restarted.KnownCapabilities(profile.ID, hash)
	if !ok || !got.Resume {
		t.Fatal("last negotiated resume capability lost")
	}
	profile.Args = []string{"changed"}
	if _, ok := restarted.KnownCapabilities(profile.ID, profileFingerprint(profile)); ok {
		t.Fatal("capabilities survived a different local Harness profile")
	}
	item, ok := restarted.First()
	if !ok || !strings.Contains(string(item.Body), "interrupted") {
		t.Fatal("restart did not append interrupted lifecycle evidence")
	}
}

func TestMachineAndHeartbeatPayloadIncludeControllerURL(t *testing.T) {
	cfg := Config{ControllerURL: "https://reachable.example.test:24443", Name: "origin-test", Roots: []string{t.TempDir()}, Capacity: 1, Harnesses: []HarnessConfig{corePeer(t, "acp-peer")}}
	r, err := NewRuntime(cfg, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.store.Close()
	for _, payload := range []map[string]any{r.machinePayload(), r.heartbeatPayload()} {
		if payload["workspaceProbe"] != true || payload["aibRuntime"] != true || payload["worktreeIfGit"] != true {
			t.Fatal("Node workspace and conditional worktree capabilities were not advertised")
		}
		if payload["controllerUrl"] != cfg.ControllerURL {
			t.Fatal("machine payload did not report the exact configured Controller URL")
		}
	}
}

func TestDiscoveryDoesNotHoldSessionMutexAndUsesCache(t *testing.T) {
	root := t.TempDir()
	profile := corePeer(t, "acp-peer")
	cfg := Config{ControllerURL: "http://127.0.0.1:24000", Name: "cache-test", Roots: []string{root}, Capacity: 1, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}
	r, err := NewRuntime(cfg, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.store.Close()
	blocked := make(chan struct{})
	release := make(chan struct{})
	refreshed := make(chan struct{})
	r.probe = func([]HarnessConfig) []Harness {
		close(blocked)
		<-release
		return []Harness{{ID: profile.ID, Name: profile.Name, Protocol: profile.Protocol, Available: true}}
	}
	go func() { r.refreshProfile(profile); close(refreshed) }()
	<-blocked
	done := make(chan map[string]any, 1)
	go func() { done <- r.machinePayload() }()
	select {
	case payload := <-done:
		hs := payload["harnesses"].([]Harness)
		if len(hs) != 1 || hs[0].Available || !strings.Contains(hs[0].Reason, "pending") {
			t.Fatal("pending discovery fabricated readiness")
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("PATH discovery blocked heartbeat/session mutex")
	}
	close(release)
	<-refreshed
	for i := 0; i < 3; i++ {
		payload := r.machinePayload()
		hs := payload["harnesses"].([]Harness)
		if !hs[0].Available {
			t.Fatal("heartbeat did not use cached availability")
		}
	}
}
func TestPermanentOutboxRejectionStopsNodeAndPreservesEntry(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("PI_CODING_AGENT_DIR", filepath.Join(home, ".pi", "agent"))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(req.URL.Path, "/events"):
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"INVALID_EVENTS","message":"contract mismatch"}}`))
		case strings.HasSuffix(req.URL.Path, "/commands"):
			_, _ = w.Write([]byte(`{"commands":[]}`))
		default:
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer server.Close()
	cfg := Config{ControllerURL: server.URL, Name: "outbox-test", Roots: []string{t.TempDir()}, Capacity: 1, Harnesses: []HarnessConfig{corePeer(t, "acp-peer")}, PollIntervalMS: 50, HeartbeatIntervalMS: 100}
	r, err := NewRuntime(cfg, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.store.Enroll("machine-test", "test-node-token"); err != nil {
		t.Fatal(err)
	}
	if err := r.store.Queue("/machines/machine-test/sessions/session-test/events", map[string]any{"events": []any{map[string]any{"eventId": "event-test", "type": "notice", "text": "durable"}}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = r.Run(ctx)
	if err == nil || !strings.Contains(err.Error(), "permanently rejected") {
		t.Fatalf("permanent contract error did not stop Node: %v", err)
	}
	if _, ok := r.store.First(); !ok {
		t.Fatal("rejected durable outbox entry was dropped")
	}
	if permanentControllerError(&ControllerError{Status: 429}) || permanentControllerError(&ControllerError{Status: 503}) {
		t.Fatal("retryable overload was classified as a permanent rejection")
	}
	if !permanentControllerError(&ControllerError{Status: 507, Code: "STATE_CAPACITY"}) {
		t.Fatal("controller history capacity requires owner intervention before more output")
	}
}
