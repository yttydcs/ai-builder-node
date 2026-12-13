package platform

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type approvalOutput struct{ bytes.Buffer }

func (*approvalOutput) Close() error { return nil }

func TestACPAutoApproveChoicesAndPending(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kinds []string
		want  string
	}{
		{"prefer session", []string{"reject_once", "allow_once", "allow_always", "allow_always"}, "2"},
		{"once", []string{"cancel", "allow_once"}, "1"},
		{"fallback", []string{"", "deny", "custom_allow"}, "2"},
		{"no allow", []string{"", "reject_once", "deny", "cancel"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, immediate := range []bool{true, false} {
				out := &approvalOutput{}
				sink := newNativeSink()
				a := &ACP{wire: &Wire{in: out}, emit: sink.emit, permissions: map[string]acpPermission{}, autoApprove: immediate}
				options := []any{}
				for i, kind := range tc.kinds {
					options = append(options, map[string]any{"optionId": string(rune('0' + i)), "kind": kind})
				}
				a.receive(map[string]any{"id": "permission", "method": "session/request_permission", "params": map[string]any{"options": options}})
				if !immediate {
					n, remaining, err := a.SetAutoApprove(context.Background(), true)
					want := 1
					if tc.want == "" {
						want = 0
					}
					if err != nil || n != want || remaining != 1-want {
						t.Fatalf("resolved %d: %v", n, err)
					}
				}
				if tc.want == "" {
					if len(a.permissions) != 1 || out.Len() != 0 {
						t.Fatal("approved a request without an allow choice")
					}
					continue
				}
				var reply map[string]any
				if err := json.Unmarshal(out.Bytes(), &reply); err != nil {
					t.Fatal(err)
				}
				if got := stringValue(objectValue(objectValue(reply, "result"), "outcome"), "optionId"); got != tc.want {
					t.Fatalf("selected %q, want %q", got, tc.want)
				}
				if len(a.permissions) != 0 {
					t.Fatal("permission still pending")
				}
				if immediate && len(sink.events) != 0 {
					t.Fatal("automatic approval emitted a waiting event")
				}
				if !immediate && sink.events[len(sink.events)-1].kind != "permission_resolved" {
					t.Fatal(sink.events)
				}
			}
		})
	}
}

func TestCodexAutoApproveChoicesAndPending(t *testing.T) {
	for _, scoped := range []bool{false, true} {
		for _, immediate := range []bool{false, true} {
			out := &approvalOutput{}
			sink := newNativeSink()
			c := &Codex{wire: &Wire{in: out}, emit: sink.emit, permissions: map[string]codexPermission{}, autoApprove: immediate}
			c.approval("approval", map[string]any{"availableDecisions": []any{"decline", "accept", "acceptForSession"}, "permissions": map[string]any{"network": true}}, scoped)
			if !immediate {
				n, remaining, err := c.SetAutoApprove(context.Background(), true)
				if err != nil || n != 1 || remaining != 0 || !c.hadAutoApprove {
					t.Fatalf("resolved %d: %v", n, err)
				}
			}
			var reply map[string]any
			if err := json.Unmarshal(out.Bytes(), &reply); err != nil {
				t.Fatal(err)
			}
			result := objectValue(reply, "result")
			if scoped {
				if result["scope"] != "session" || objectValue(result, "permissions")["network"] != true {
					t.Fatal(result)
				}
			} else if result["decision"] != "acceptForSession" {
				t.Fatal(result)
			}
			if len(c.permissions) != 0 {
				t.Fatal("permission still pending")
			}
			if immediate && len(sink.events) != 0 {
				t.Fatal("automatic approval emitted a waiting event")
			}
			if !immediate && sink.events[len(sink.events)-1].kind != "permission_resolved" {
				t.Fatal(sink.events)
			}
			if _, _, err := c.SetAutoApprove(context.Background(), false); err != nil || c.autoApprove {
				t.Fatal(err)
			}
		}
	}
	for _, choice := range []string{"acceptForSession", "accept", "grant-session", "grant-turn"} {
		got, ok := codexAutoApproveResponse(map[string]any{choice: choice, "deny": "deny"})
		if !ok || got != choice {
			t.Fatal(choice, got)
		}
	}
	if _, ok := codexAutoApproveResponse(map[string]any{"deny": "deny"}); ok {
		t.Fatal("selected denial")
	}
}

// A real child process echoes the received public protocol parameters so both
// thread and turn schema fields are verified without accessing a provider.
func TestAutoApproveCodexPeer(t *testing.T) {
	if os.Args[len(os.Args)-1] != "auto-approve-codex" {
		return
	}
	scan := bufio.NewScanner(os.Stdin)
	enc := json.NewEncoder(os.Stdout)
	var opened map[string]any
	for scan.Scan() {
		var m map[string]any
		if json.Unmarshal(scan.Bytes(), &m) != nil {
			os.Exit(2)
		}
		p := objectValue(m, "params")
		reply := func(result any) { _ = enc.Encode(map[string]any{"id": m["id"], "result": result}) }
		switch stringValue(m, "method") {
		case "initialize":
			reply(map[string]any{})
		case "config/read":
			reply(map[string]any{"config": map[string]any{"model": "fixture-model"}})
		case "model/list":
			reply(map[string]any{"data": []any{map[string]any{"model": "fixture-model", "isDefault": true}}})
		case "thread/read":
			cwd, _ := os.Getwd()
			reply(map[string]any{"thread": map[string]any{"id": "thread", "cwd": cwd}})
		case "thread/start", "thread/resume":
			opened = p
			cwd, _ := os.Getwd()
			reply(map[string]any{"thread": map[string]any{"id": "thread", "cwd": cwd}, "model": "fixture-model"})
		case "turn/start":
			reply(map[string]any{"turn": map[string]any{"id": "turn"}})
			raw, _ := json.Marshal(map[string]any{"open": opened, "turn": p})
			_ = enc.Encode(map[string]any{"method": "item/agentMessage/delta", "params": map[string]any{"threadId": "thread", "delta": string(raw)}})
			_ = enc.Encode(map[string]any{"method": "turn/completed", "params": map[string]any{"threadId": "thread", "turn": map[string]any{"id": "turn", "status": "completed"}}})
		}
	}
	os.Exit(0)
}

func TestCodexAutoApprovePublicSchema(t *testing.T) {
	for _, options := range []SessionOptions{{}, {AutoApprove: true}, {ResetAutoApprove: true}, {AutoApprove: true, ResetAutoApprove: true}} {
		enabled := options.AutoApprove
		for _, resume := range []string{"", "thread"} {
			sink := newNativeSink()
			profile := nativeProfile(t, "auto-approve-codex")
			profile.Args = []string{"-test.run=^TestAutoApproveCodexPeer$", "--", "auto-approve-codex"}
			adapter, _ := NewCodex(profile, t.TempDir(), sink.emit)
			c := adapter.(*Codex)
			t.Cleanup(func() { _ = c.Close() })
			ctx := nativeContext(t)
			if err := c.Configure(SessionOptions{AutoApprove: enabled, ResetAutoApprove: options.ResetAutoApprove, SuppressReplay: true}); err != nil {
				t.Fatal(err)
			}
			if _, _, err := c.Open(ctx, resume); err != nil {
				t.Fatal(err)
			}
			check := func(policy, sandbox string) {
				if err := c.Prompt(ctx, "echo"); err != nil {
					t.Fatal(err)
				}
				var got map[string]any
				if err := json.Unmarshal([]byte(sink.wait(t, "assistant_delta").text), &got); err != nil {
					t.Fatal(err)
				}
				op, turn := objectValue(got, "open"), objectValue(got, "turn")
				if enabled {
					if op["approvalPolicy"] != "never" || op["sandbox"] != "danger-full-access" {
						t.Fatal(op)
					}
				} else if options.ResetAutoApprove {
					if op["approvalPolicy"] != "on-request" || op["sandbox"] != "workspace-write" {
						t.Fatal(op)
					}
				} else if op["approvalPolicy"] != nil || op["sandbox"] != nil {
					t.Fatal(op)
				}
				if policy == "" {
					if turn["approvalPolicy"] != nil || turn["sandboxPolicy"] != nil {
						t.Fatal(turn)
					}
				} else if turn["approvalPolicy"] != policy || objectValue(turn, "sandboxPolicy")["type"] != sandbox {
					t.Fatal(turn)
				}
				if turn["sandbox"] != nil || op["sandboxPolicy"] != nil {
					t.Fatal("mixed thread and turn schema")
				}
			}
			if enabled {
				check("never", "dangerFullAccess")
			} else if options.ResetAutoApprove {
				check("on-request", "workspaceWrite")
			} else {
				check("", "")
			}
			if _, _, err := c.SetAutoApprove(ctx, true); err != nil {
				t.Fatal(err)
			}
			check("never", "dangerFullAccess")
			if _, _, err := c.SetAutoApprove(ctx, false); err != nil {
				t.Fatal(err)
			}
			check("on-request", "workspaceWrite")
		}
	}
}

func TestCodexPermissionModePublicSchema(t *testing.T) {
	for _, tc := range []struct {
		mode, policy, sandbox, sandboxType string
		autoApprove                        bool
	}{
		{"read_only", "on-request", "read-only", "readOnly", false},
		{"workspace_write", "on-request", "workspace-write", "workspaceWrite", false},
		{"full_access", "never", "danger-full-access", "dangerFullAccess", false},
		{"read_only", "on-request", "read-only", "readOnly", true},
	} {
		for _, resume := range []string{"", "thread"} {
			name := fmt.Sprintf("%s/autoApprove=%t/resume=%t", tc.mode, tc.autoApprove, resume != "")
			t.Run(name, func(t *testing.T) {
				c, sink := newCodexPermissionPeer(t)
				ctx := nativeContext(t)
				if err := c.Configure(SessionOptions{
					ConfigOptions: map[string]string{"permission_mode": tc.mode},
					AutoApprove:   tc.autoApprove, SuppressReplay: true,
				}); err != nil {
					t.Fatal(err)
				}
				if _, _, err := c.Open(ctx, resume); err != nil {
					t.Fatal(err)
				}
				var confirmed NativeConfigResult
				done, err := c.startInput(ctx, PromptInput{Text: "echo", ConfigOptions: map[string]string{}}, true, &confirmed)
				if err != nil {
					t.Fatal(err)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				opened, turn := codexPermissionCalls(t, sink)
				if opened["approvalPolicy"] != tc.policy || opened["sandbox"] != tc.sandbox || opened["sandboxPolicy"] != nil {
					t.Fatal(opened)
				}
				if turn["approvalPolicy"] != tc.policy || objectValue(turn, "sandboxPolicy")["type"] != tc.sandboxType || turn["sandbox"] != nil {
					t.Fatal(turn)
				}
				if confirmed.State != "confirmed" || confirmed.ConfigOptions["permission_mode"] != tc.mode {
					t.Fatal(confirmed)
				}
			})
		}
	}
}

func TestCodexPermissionModeSurvivesModelFallback(t *testing.T) {
	for _, tc := range []struct{ mode, policy, sandbox, sandboxType string }{
		{"read_only", "on-request", "read-only", "readOnly"},
		{"", "never", "danger-full-access", "dangerFullAccess"},
	} {
		t.Run(tc.sandbox, func(t *testing.T) {
			c, sink := newCodexPermissionPeer(t)
			ctx := nativeContext(t)
			options := SessionOptions{ModelID: "missing-model", AutoApprove: true}
			if tc.mode != "" {
				options.ConfigOptions = map[string]string{"permission_mode": tc.mode}
			}
			if err := c.Configure(options); err != nil {
				t.Fatal(err)
			}
			if _, _, err := c.Open(ctx, ""); err != nil {
				t.Fatal(err)
			}
			checkFallback := func() {
				t.Helper()
				fallback := c.takeModelFallback()
				if fallback == nil || fallback.actual.State != "confirmed" || fallback.actual.ModelID != "fixture-model" || fallback.actual.ConfigOptions["permission_mode"] != tc.mode {
					t.Fatalf("unexpected fallback: %#v", fallback)
				}
			}
			checkFallback()
			done, err := c.StartConfiguredMessage(ctx, "echo", "missing-model", nil, map[string]string{})
			if err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			checkFallback()
			opened, turn := codexPermissionCalls(t, sink)
			if opened["approvalPolicy"] != tc.policy || opened["sandbox"] != tc.sandbox || turn["approvalPolicy"] != tc.policy || objectValue(turn, "sandboxPolicy")["type"] != tc.sandboxType {
				t.Fatal(opened, turn)
			}
		})
	}
}

func TestCodexPermissionModeChangesOnTurn(t *testing.T) {
	c, sink := newCodexPermissionPeer(t)
	ctx := nativeContext(t)
	if err := c.Configure(SessionOptions{ModelID: "fixture-model", AutoApprove: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	done, err := c.StartConfiguredMessage(ctx, "echo", "", nil, map[string]string{"permission_mode": "read_only"})
	if err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := c.StartConfiguredMessage(ctx, "echo", "missing-model", nil, map[string]string{"permission_mode": "unknown"}); err == nil {
		t.Fatal("accepted an invalid permission mode during model fallback")
	}
	if err := c.Prompt(ctx, "echo again"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		opened, turn := codexPermissionCalls(t, sink)
		if opened["sandbox"] != "danger-full-access" || turn["approvalPolicy"] != "on-request" || objectValue(turn, "sandboxPolicy")["type"] != "readOnly" {
			t.Fatal(opened, turn)
		}
	}
}

func newCodexPermissionPeer(t *testing.T) (*Codex, *nativeSink) {
	t.Helper()
	sink := newNativeSink()
	profile := nativeProfile(t, "auto-approve-codex")
	profile.Args = []string{"-test.run=^TestAutoApproveCodexPeer$", "--", "auto-approve-codex"}
	adapter, err := NewCodex(profile, t.TempDir(), sink.emit)
	if err != nil {
		t.Fatal(err)
	}
	c := adapter.(*Codex)
	t.Cleanup(func() { _ = c.Close() })
	return c, sink
}

func codexPermissionCalls(t *testing.T, sink *nativeSink) (map[string]any, map[string]any) {
	t.Helper()
	var got map[string]any
	if err := json.Unmarshal([]byte(sink.wait(t, "assistant_delta").text), &got); err != nil {
		t.Fatal(err)
	}
	return objectValue(got, "open"), objectValue(got, "turn")
}

func TestRuntimeAutoApproveCommands(t *testing.T) {
	root := t.TempDir()
	r, err := NewRuntime(Config{ControllerURL: "http://127.0.0.1:24000", Name: "auto-approve", Roots: []string{root}, Capacity: 1, Harnesses: []HarnessConfig{corePeer(t, "acp-peer")}}, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.ctx = nativeContext(t)
	defer func() { r.shutdown(); _ = r.store.Close() }()
	if err := r.store.Enroll("machine-auto", "test-token"); err != nil {
		t.Fatal(err)
	}
	open := Command{SessionID: "session-auto", Type: "open", Payload: map[string]any{"harnessId": "peer", "cwd": root, "autoApprove": "true"}}
	if err := r.execute(open); err == nil {
		t.Fatal("accepted a string boolean")
	}
	open.Payload["autoApprove"] = true
	open.Payload["resetAutoApprove"] = "true"
	if err := r.execute(open); err == nil {
		t.Fatal("accepted a nonboolean resetAutoApprove")
	}
	open.Payload["resetAutoApprove"] = true
	if err := r.execute(open); err != nil {
		t.Fatal(err)
	}
	s := r.sessions[open.SessionID]
	if !s.autoApprove || !s.adapter.(*ACP).isAutoApprove() {
		t.Fatal("open lost autoApprove")
	}
	if err := r.execute(Command{SessionID: open.SessionID, Type: "message", Payload: map[string]any{"text": "permission", "autoApprove": true}}); err != nil {
		t.Fatal(err)
	}
	for _, payload := range []map[string]any{nil, {"autoApprove": nil}, {"autoApprove": "true"}, {"autoApprove": true, "extra": true}} {
		if err := r.execute(Command{SessionID: "missing", Type: "set_auto_approve", Payload: payload}); err == nil {
			t.Fatal("accepted invalid toggle", payload)
		}
	}
	if err := r.execute(Command{SessionID: "missing", Type: "set_auto_approve", Payload: map[string]any{"autoApprove": true}}); err != nil {
		t.Fatal(err)
	}
	if err := r.execute(Command{SessionID: open.SessionID, Type: "message", Payload: map[string]any{"text": "echo", "autoApprove": false}}); err != nil {
		t.Fatal(err)
	}
	if s.autoApprove || s.adapter.(*ACP).isAutoApprove() {
		t.Fatal("message did not turn approval off")
	}
	for _, busy := range []bool{false, true} {
		s.busy = busy
		a := s.adapter.(*ACP)
		a.permissions["pending"] = acpPermission{rpcID: "native", ordered: []acpPermissionOption{{"allow", "allow_once"}}}
		if err := r.execute(Command{SessionID: open.SessionID, Type: "set_auto_approve", Payload: map[string]any{"autoApprove": true}}); err != nil {
			t.Fatal(err)
		}
		var body struct {
			Events []Event `json:"events"`
		}
		if err := json.Unmarshal(r.store.data.Outbox[len(r.store.data.Outbox)-1].Body, &body); err != nil {
			t.Fatal(err)
		}
		want := "idle"
		if busy {
			want = "running"
		}
		if len(body.Events) != 1 || body.Events[0].Data["status"] != want {
			t.Fatal(body)
		}
		a.permissions["allow"] = acpPermission{rpcID: "native-allow", ordered: []acpPermissionOption{{"allow", "allow_once"}}}
		a.permissions["deny"] = acpPermission{rpcID: "native-deny", options: map[string]string{"deny": "reject"}, ordered: []acpPermissionOption{{"reject", "reject_once"}}}
		before := len(r.store.data.Outbox)
		if err := r.execute(Command{SessionID: open.SessionID, Type: "set_auto_approve", Payload: map[string]any{"autoApprove": true}}); err != nil {
			t.Fatal(err)
		}
		if len(a.permissions) != 1 {
			t.Fatal("lost deny-only request")
		}
		for _, item := range r.store.data.Outbox[before:] {
			if err := json.Unmarshal(item.Body, &body); err != nil {
				t.Fatal(err)
			}
			for _, event := range body.Events {
				if event.Type == "status" {
					t.Fatal("resumed with a pending denial", event)
				}
			}
		}
		if err := a.Permission(r.ctx, "deny", "deny"); err != nil {
			t.Fatal("manual denial failed", err)
		}
	}
}

type reentrantApprovalOutput struct {
	approvalOutput
	onWrite func()
}

func (w *reentrantApprovalOutput) Write(raw []byte) (int, error) {
	w.onWrite()
	return w.Buffer.Write(raw)
}

func TestAutoApproveReplyDoesNotBlockPermissionReader(t *testing.T) {
	for _, codex := range []bool{false, true} {
		sink := newNativeSink()
		out := &reentrantApprovalOutput{}
		wire := &Wire{in: out}
		var adapter autoApproveAdapter
		if codex {
			c := &Codex{wire: wire, emit: sink.emit, permissions: map[string]codexPermission{"allow": {id: "native", responses: map[string]any{"accept": map[string]any{"decision": "accept"}}}}}
			adapter = c
			out.onWrite = func() { c.approval("deny", map[string]any{"availableDecisions": []any{"decline"}}, false) }
		} else {
			a := &ACP{wire: wire, emit: sink.emit, permissions: map[string]acpPermission{"allow": {rpcID: "native", ordered: []acpPermissionOption{{"allow", "allow_once"}}}}}
			adapter = a
			out.onWrite = func() {
				a.receive(map[string]any{"id": "deny", "method": "session/request_permission", "params": map[string]any{"options": []any{map[string]any{"optionId": "deny", "kind": "reject_once"}}}})
			}
		}
		done := make(chan error, 1)
		go func() {
			resolved, remaining, err := adapter.SetAutoApprove(context.Background(), true)
			if err == nil && (resolved != 1 || remaining != 1) {
				err = fmt.Errorf("resolved=%d remaining=%d", resolved, remaining)
			}
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("reply blocked the permission reader")
		}
	}
}

func TestAutoApproveOrdersPendingPublicationAndResolution(t *testing.T) {
	for _, codex := range []bool{false, true} {
		sink := newNativeSink()
		entered, release := make(chan struct{}), make(chan struct{})
		emit := func(kind, text string, data map[string]any) error {
			if kind == "permission_request" {
				close(entered)
				<-release
			}
			return sink.emit(kind, text, data)
		}
		var adapter autoApproveAdapter
		var receive func()
		wire := &Wire{in: &approvalOutput{}}
		if codex {
			c := &Codex{wire: wire, emit: emit, permissions: map[string]codexPermission{}}
			adapter = c
			receive = func() { c.approval("id", map[string]any{}, false) }
		} else {
			a := &ACP{wire: wire, emit: emit, permissions: map[string]acpPermission{}}
			adapter = a
			receive = func() {
				a.receive(map[string]any{"id": "id", "method": "session/request_permission", "params": map[string]any{"options": []any{map[string]any{"optionId": "allow", "kind": "allow_once"}}}})
			}
		}
		published := make(chan struct{})
		go func() { receive(); close(published) }()
		<-entered
		resolved := make(chan error, 1)
		go func() { _, _, err := adapter.SetAutoApprove(context.Background(), true); resolved <- err }()
		select {
		case err := <-resolved:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("toggle blocked behind permission publication")
		}
		close(release)
		<-published
		if len(sink.events) != 4 || sink.events[0].kind != "permission_request" || sink.events[1].data["status"] != "waiting_permission" || sink.events[2].kind != "permission_resolved" || sink.events[3].data["status"] != "running" {
			t.Fatal(sink.events)
		}
	}
}

func TestACPRejectsOversizedPermissionOptions(t *testing.T) {
	out := &approvalOutput{}
	sink := newNativeSink()
	a := &ACP{wire: &Wire{in: out}, emit: sink.emit, permissions: map[string]acpPermission{}}
	options := []any{map[string]any{"optionId": "allow", "name": strings.Repeat("x", 1<<20)}}
	a.receive(map[string]any{"id": "req", "method": "session/request_permission", "params": map[string]any{"options": options}})
	if !bytes.Contains(out.Bytes(), []byte("permission options exceed size limit")) || len(sink.events) != 0 || len(a.permissions) != 0 {
		t.Fatal("oversized options must receive an explicit RPC error without a pending approval")
	}
}

func TestPermissionOptionsDeduplicatedAndBounded(t *testing.T) {
	sink := newNativeSink()
	a := &ACP{emit: sink.emit, permissions: map[string]acpPermission{}}
	var options []any
	for i := range 40 {
		option := map[string]any{"optionId": fmt.Sprint(i), "kind": "allow_once"}
		options = append(options, option, option)
	}
	a.receive(map[string]any{"id": "req", "method": "session/request_permission", "params": map[string]any{"options": options}})
	data := sink.wait(t, "permission_request").data
	p := a.permissions[stringValue(data, "requestId")]
	shown := data["options"].([]any)
	if len(shown) != 32 || len(p.options) != 32 {
		t.Fatal(len(shown), len(p.options))
	}
	for i, option := range shown {
		if p.options[stringValue(option.(map[string]any), "id")] != fmt.Sprint(i) {
			t.Fatal("incorrect native mapping", i)
		}
	}

	sink = newNativeSink()
	c := &Codex{emit: sink.emit, permissions: map[string]codexPermission{}}
	first := map[string]any{"acceptWithExecpolicyAmendment": "first"}
	second := map[string]any{"acceptWithExecpolicyAmendment": "second"}
	c.approval("req", map[string]any{"availableDecisions": []any{"accept", "accept", first, second}}, false)
	data = sink.wait(t, "permission_request").data
	responses := c.permissions[stringValue(data, "requestId")].responses
	amendment := objectValue(responses, "acceptWithAmendment")
	if len(data["options"].([]any)) != 2 || objectValue(amendment, "decision")["acceptWithExecpolicyAmendment"] != "first" {
		t.Fatal("duplicate Codex decisions changed approval mapping")
	}
}
