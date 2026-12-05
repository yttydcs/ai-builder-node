package platform

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestClassifyAccountFailure(t *testing.T) {
	for _, tc := range []struct{ text, kind string }{
		{"usage_limit_reached", "quota_exhausted"}, {"You've hit your usage limit", "quota_exhausted"},
		{"401 Unauthorized", "auth_required"},
		{`Harness RPC error: {"code": 401,"message":"upstream rejected"}`, "auth_required"},
		{`{"code":"401","message":"upstream rejected"}`, "auth_required"},
		{"code: 401", "auth_required"}, {"RPC error 401: upstream rejected", "auth_required"},
		{"RPC error 429: upstream rejected", "quota_exhausted"},
		{`{"code":4010}`, ""}, {"RPC error 401.go failed", ""}, {`{"code":401.5}`, ""}, {"rpc_error_401.go failed", ""}, {"RESOURCE_EXHAUSTED", "quota_exhausted"},
		{`Harness RPC error: {"code":429,"message":"upstream rejected"}`, "quota_exhausted"},
		{"UNAUTHENTICATED", "auth_required"}, {"insufficient_quota", "quota_exhausted"},
		{"no API key found", "auth_required"}, {"please run codex login", "auth_required"},
		{"exit status 1", ""}, {"rate_limiter_test.go failed", ""}, {"open file quota.json: file not found", ""},
	} {
		t.Run(tc.text, func(t *testing.T) {
			info := classifyAccountFailure(errors.New(tc.text), "", true)
			if tc.kind == "" {
				if info != nil {
					t.Fatalf("false positive: %+v", info)
				}
				return
			}
			if info == nil || info.Kind != tc.kind || !info.TurnHadProgress {
				t.Fatalf("classification %+v", info)
			}
		})
	}
	if classifyAccountFailure(nil, "usage_limit_reached", true) != nil {
		t.Fatal("successful retry classified as failure")
	}
	info := classifyAccountFailure(errors.New("turn failed"), "usage_limit_reached", false)
	if info == nil || info.TurnHadProgress {
		t.Fatal(info)
	}
}

// The peer is this test executable; it never invokes an installed provider CLI.
func TestAccountFailureProtocolPeer(t *testing.T) {
	mode := os.Args[len(os.Args)-1]
	if !strings.HasPrefix(mode, "account-failure-peer-") {
		return
	}
	scan := bufio.NewScanner(os.Stdin)
	enc := json.NewEncoder(os.Stdout)
	send := func(v any) { _ = enc.Encode(v) }
	exit := func() {
		if strings.Contains(mode, "exit") {
			fmt.Fprintln(os.Stderr, "http 429 quota_exceeded")
			os.Exit(19)
		}
	}
	for scan.Scan() {
		var m map[string]any
		if json.Unmarshal(scan.Bytes(), &m) != nil {
			os.Exit(2)
		}
		method := stringValue(m, "method")
		if method == "" {
			method = stringValue(m, "type")
		}
		reply := func(result any) { send(map[string]any{"jsonrpc": "2.0", "id": m["id"], "result": result}) }
		switch method {
		case "initialize":
			reply(map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"loadSession": true}})
		case "session/new", "thread/start":
			if strings.HasSuffix(mode, "open") {
				send(map[string]any{"jsonrpc": "2.0", "id": m["id"], "error": map[string]any{"code": 401, "message": "upstream rejected"}})
			} else {
				reply(map[string]any{"sessionId": "native-failure-peer", "thread": map[string]any{"id": "native-failure-peer"}})
			}
		case "session/prompt":
			if strings.Contains(mode, "progress") {
				send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": "native-failure-peer", "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "already worked"}}}})
			}
			exit()
			send(map[string]any{"jsonrpc": "2.0", "id": m["id"], "error": map[string]any{"code": 429, "message": "RESOURCE_EXHAUSTED", "data": map[string]any{"reason": "quota_exceeded"}}})
		case "turn/start":
			reply(map[string]any{"turn": map[string]any{"id": "turn-failure"}})
			if strings.HasSuffix(mode, "retry") {
				send(map[string]any{"method": "error", "params": map[string]any{"willRetry": true, "error": map[string]any{"message": "usage_limit_reached"}}})
				send(map[string]any{"method": "turn/completed", "params": map[string]any{"turn": map[string]any{"id": "turn-failure", "status": "completed"}}})
				continue
			}
			if strings.Contains(mode, "progress") {
				send(map[string]any{"method": "item/agentMessage/delta", "params": map[string]any{"delta": "already worked"}})
			}
			exit()
			send(map[string]any{"method": "turn/completed", "params": map[string]any{"turn": map[string]any{"id": "turn-failure", "status": "failed", "error": map[string]any{"message": "provider failed", "codexErrorInfo": "usage_limit_reached", "additionalDetails": "http 429"}}}})
		case "new_session":
			if strings.HasSuffix(mode, "open") {
				send(map[string]any{"type": "response", "id": m["id"], "success": false, "error": "no API key found"})
				continue
			}
			send(map[string]any{"type": "response", "id": m["id"], "success": true, "data": map[string]any{}})
		case "get_state":
			cwd, _ := os.Getwd()
			send(map[string]any{"type": "response", "id": m["id"], "success": true, "data": map[string]any{"sessionFile": filepath.Join(cwd, "fake-session.jsonl")}})
		case "prompt":
			send(map[string]any{"type": "response", "id": m["id"], "success": true, "data": map[string]any{"disposition": "started"}})
			if strings.Contains(mode, "progress") {
				send(map[string]any{"type": "tool_execution_start", "toolName": "fake-work"})
			}
			exit()
			send(map[string]any{"type": "agent_end", "stopReason": "error", "errorMessage": "insufficient_quota"})
		default:
			if m["id"] != nil {
				reply(map[string]any{})
			}
		}
	}
	os.Exit(0)
}

func TestRuntimeAccountFailureReceipts(t *testing.T) {
	for _, protocol := range []string{"acp", "codex-app-server", "pi-rpc"} {
		for _, suffix := range []string{"early", "progress", "exit", "exit-progress", "open"} {
			progress := strings.Contains(suffix, "progress")
			t.Run(protocol+"/"+suffix, func(t *testing.T) {
				cwd := t.TempDir()
				exe, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				mode := "account-failure-peer-" + suffix
				profile := HarnessConfig{ID: "fixture", Name: "fake provider", Protocol: protocol, Command: exe, Args: []string{"-test.run=^TestAccountFailureProtocolPeer$", "--", mode}}
				r, err := NewRuntime(Config{ControllerURL: "https://controller.test", Name: "account failure fixture", Roots: []string{cwd}, Capacity: 1, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}, filepath.Join(t.TempDir(), "state.json"))
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				r.ctx = ctx
				r.accounts = newAccountSyncFixture(t).engine
				t.Cleanup(func() { cancel(); r.shutdown(); r.wg.Wait(); _ = r.store.Close() })
				if err := r.store.Enroll("machine-failure", "test-token"); err != nil {
					t.Fatal(err)
				}
				open := Command{ID: "open-failure", MachineID: "machine-failure", SessionID: "session-failure", Type: "open", Payload: map[string]any{"harnessId": "fixture", "cwd": cwd}}
				c := open
				kind := "quota_exhausted"
				if suffix == "open" {
					kind = "auth_required"
				} else {
					if err := r.open(open); err != nil {
						t.Fatal(err)
					}
					c = Command{ID: "message-failure", MachineID: open.MachineID, SessionID: open.SessionID, Type: "message", Payload: map[string]any{"text": "fake task"}}
				}
				if err := r.dispatch(c); err != nil {
					t.Fatal(err)
				}
				var raw []byte
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					r.store.mu.Lock()
					record := r.store.data.Commands[c.ID]
					if record.Complete {
						raw, _ = json.Marshal(record.Result)
					}
					r.store.mu.Unlock()
					if raw != nil {
						break
					}
					time.Sleep(time.Millisecond)
				}
				if raw == nil {
					t.Fatal("account failure command never completed")
				}

				var result struct {
					OK      bool                `json:"ok"`
					Failure *AccountFailureInfo `json:"accountFailure"`
				}
				_ = json.Unmarshal(raw, &result)
				if result.OK || result.Failure == nil || result.Failure.Kind != kind || result.Failure.TurnHadProgress != progress {
					t.Fatalf("wrong receipt %s", raw)
				}
				r.store.mu.Lock()
				outbox := append([]Outgoing{}, r.store.data.Outbox...)
				r.store.mu.Unlock()
				for _, out := range outbox {
					encoded, _ := json.Marshal(out)
					if strings.Contains(string(encoded), `"type":"error"`) || strings.Contains(string(encoded), `"status":"interrupted"`) {
						t.Fatal("premature terminal error", string(encoded))
					}
				}
			})
		}
	}
}

func TestCodexRecoverableAccountErrorIgnored(t *testing.T) {
	exe, _ := os.Executable()
	profile := HarnessConfig{ID: "fixture", Name: "fake Codex", Protocol: "codex-app-server", Command: exe, Args: []string{"-test.run=^TestAccountFailureProtocolPeer$", "--", "account-failure-peer-retry"}}
	sink := newNativeSink()
	adapter, _ := NewCodex(profile, t.TempDir(), sink.emit)
	defer adapter.Close()
	ctx := nativeContext(t)
	if _, _, err := adapter.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if err := adapter.Prompt(ctx, "retry"); err != nil {
		t.Fatal(err)
	}
	for _, event := range sink.events {
		if event.kind == "error" {
			t.Fatal("retry emitted terminal error")
		}
	}
}
