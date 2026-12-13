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
	"sync"
	"testing"
	"time"
)

type nativeEvent struct {
	kind, text string
	data       map[string]any
}
type nativeSink struct {
	mu      sync.Mutex
	events  []nativeEvent
	changed chan nativeEvent
}

func newNativeSink() *nativeSink { return &nativeSink{changed: make(chan nativeEvent, 100)} }
func (s *nativeSink) emit(kind, text string, data map[string]any) error {
	s.mu.Lock()
	s.events = append(s.events, nativeEvent{kind, text, data})
	s.mu.Unlock()
	select {
	case s.changed <- nativeEvent{kind, text, data}:
	default:
	}
	return nil
}
func (s *nativeSink) wait(t *testing.T, kind string) nativeEvent {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case event := <-s.changed:
			if event.kind == kind {
				return event
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for native event %q", kind)
			return nativeEvent{}
		}
	}
}
func nativeProfile(t *testing.T, mode string) HarnessConfig {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return HarnessConfig{ID: mode, Name: mode, Command: executable, Args: []string{"-test.run=^TestNativeProtocolPeer$", "--", mode}}
}
func nativeContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestCodexPublicProtocolLifecycle(t *testing.T) {
	sink := newNativeSink()
	adapter, err := NewCodex(nativeProfile(t, "native-codex"), t.TempDir(), sink.emit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = adapter.Close() })
	ctx := nativeContext(t)
	id, caps, err := adapter.Open(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if id != "thread-native" || !caps.Prompt || !caps.Interrupt || !caps.Permissions || !caps.Resume || !caps.Steer {
		t.Fatalf("unexpected open %q %+v", id, caps)
	}
	if err = adapter.Prompt(ctx, "你好 🖥️\u2028stream"); err != nil {
		t.Fatal(err)
	}
	if got := sink.wait(t, "assistant_delta").text; got != "echo:你好 🖥️\u2028stream" {
		t.Fatalf("UTF-8 delta %q", got)
	}
	if err = adapter.Prompt(ctx, "early"); err != nil {
		t.Fatalf("completion before start response lost: %v", err)
	}
	finished := make(chan error, 1)
	go func() { finished <- adapter.Prompt(ctx, "permission") }()
	permission := sink.wait(t, "permission_request")
	requestID := stringValue(permission.data, "requestId")
	if err = adapter.Permission(ctx, requestID, "not-offered"); err == nil {
		t.Fatal("accepted unoffered native permission")
	}
	if err = adapter.Permission(ctx, requestID, "accept"); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("approval did not complete turn")
	}
	if err = adapter.Permission(ctx, requestID, "accept"); err == nil {
		t.Fatal("answered a resolved permission twice")
	}
	holdDone, err := adapter.StartPrompt(ctx, "hold")
	if err != nil {
		t.Fatal(err)
	}
	sink.wait(t, "tool_call")
	if err = adapter.Prompt(ctx, "busy"); err == nil {
		t.Fatal("accepted parallel native turn")
	}
	if err = adapter.Interrupt(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-holdDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("interrupt did not complete turn")
	}
	if err = adapter.Prompt(ctx, "failure"); err == nil || !strings.Contains(err.Error(), "provider unavailable") {
		t.Fatalf("failed turn was hidden: %v", err)
	}
}

func TestCodexDocumentedResume(t *testing.T) {
	sink := newNativeSink()
	adapter, _ := NewCodex(nativeProfile(t, "native-codex"), t.TempDir(), sink.emit)
	t.Cleanup(func() { _ = adapter.Close() })
	id, _, err := adapter.Open(nativeContext(t), "thread-saved")
	if err != nil {
		t.Fatal(err)
	}
	if id != "thread-saved" {
		t.Fatalf("wrong resumed identity %q", id)
	}
	if sink.wait(t, "assistant_message").text != "saved Codex history" {
		t.Fatal("history not replayed")
	}
	quietSink := newNativeSink()
	quietAdapter, err := NewCodex(nativeProfile(t, "native-codex"), t.TempDir(), quietSink.emit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = quietAdapter.Close() })
	if err = quietAdapter.(advancedAdapter).Configure(SessionOptions{SuppressReplay: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, err = quietAdapter.Open(nativeContext(t), "thread-saved"); err != nil {
		t.Fatal(err)
	}
	quietSink.mu.Lock()
	replayedCount := len(quietSink.events)
	quietSink.mu.Unlock()
	if replayedCount != 0 {
		t.Fatalf("expected SuppressReplay to suppress historical turns, got %d events", replayedCount)
	}
}

func TestPiRPCSettledAndResume(t *testing.T) {
	sink := newNativeSink()
	cwd := t.TempDir()
	adapter, err := NewPi(nativeProfile(t, "native-pi"), cwd, sink.emit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = adapter.Close() })
	ctx := nativeContext(t)
	id, caps, err := adapter.Open(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if id != filepath.Join(cwd, "native-session.jsonl") || !caps.Resume || caps.Permissions || caps.Steer {
		t.Fatalf("wrong Pi native identity/caps %q %+v", id, caps)
	}
	if err = adapter.Prompt(ctx, "early"); err != nil {
		t.Fatalf("early settled lost: %v", err)
	}
	if err = adapter.Prompt(ctx, "handled"); err != nil {
		t.Fatalf("handled command waited for nonexistent run: %v", err)
	}
	if err = adapter.Prompt(ctx, "你好 🖥️\u2028stream"); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- adapter.Prompt(ctx, "retry") }()
	sink.wait(t, "tool_call")
	select {
	case err = <-finished:
		t.Fatalf("returned on low-level agent_end before settled: %v", err)
	case <-time.After(40 * time.Millisecond):
	}
	if err = adapter.Prompt(ctx, "busy"); err == nil {
		t.Fatal("accepted concurrent Pi prompt")
	}
	if err = adapter.Interrupt(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Pi abort did not settle")
	}
	if err = adapter.Prompt(ctx, "failure"); err == nil || !strings.Contains(err.Error(), "provider unavailable") {
		t.Fatalf("Pi provider failure hidden: %v", err)
	}
	if err = adapter.Permission(ctx, "unknown", "allow"); err == nil {
		t.Fatal("Pi falsely claimed universal approval support")
	}
	if err = adapter.Close(); err != nil {
		t.Fatal(err)
	}
	resumed, _ := NewPi(nativeProfile(t, "native-pi"), cwd, sink.emit)
	t.Cleanup(func() { _ = resumed.Close() })
	nativeID, _, err := resumed.Open(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if nativeID != id {
		t.Fatalf("resume changed native path %q", nativeID)
	}
	sink.wait(t, "assistant_message")
}

func TestPiRejectsNonPathResumeAndFailedCommand(t *testing.T) {
	sink := newNativeSink()
	adapter, _ := NewPi(nativeProfile(t, "native-pi"), t.TempDir(), sink.emit)
	if _, _, err := adapter.Open(nativeContext(t), "uuid-not-path"); err == nil {
		t.Fatal("Pi accepted session UUID as file path")
	}
	adapter, _ = NewPi(nativeProfile(t, "native-pi"), t.TempDir(), sink.emit)
	t.Cleanup(func() { _ = adapter.Close() })
	ctx := nativeContext(t)
	if _, _, err := adapter.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if err := adapter.Prompt(ctx, "reject"); err == nil {
		t.Fatal("Pi command rejection swallowed")
	}
}

func TestNativeUnexpectedExitIsInterrupted(t *testing.T) {
	for _, test := range []struct {
		name       string
		newAdapter func(HarnessConfig, string, Emit) (Adapter, error)
	}{{"native-codex", NewCodex}, {"native-pi", NewPi}} {
		t.Run(test.name, func(t *testing.T) {
			sink := newNativeSink()
			adapter, _ := test.newAdapter(nativeProfile(t, test.name), t.TempDir(), sink.emit)
			t.Cleanup(func() { _ = adapter.Close() })
			ctx := nativeContext(t)
			if _, _, err := adapter.Open(ctx, ""); err != nil {
				t.Fatal(err)
			}
			if err := adapter.Prompt(ctx, "exit"); err == nil {
				t.Fatal("unexpected process exit was reported successful")
			}
			status := sink.wait(t, "status")
			if stringValue(status.data, "status") != "interrupted" {
				t.Fatalf("unexpected exit status: %+v", status)
			}
		})
	}
}

func TestNativeSetupHonorsCallerDeadline(t *testing.T) {
	for _, test := range []struct {
		name       string
		newAdapter func(HarnessConfig, string, Emit) (Adapter, error)
	}{{"codex", NewCodex}, {"pi", NewPi}} {
		t.Run(test.name, func(t *testing.T) {
			adapter, _ := test.newAdapter(nativeProfile(t, "native-stall"), t.TempDir(), newNativeSink().emit)
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			if _, _, err := adapter.Open(ctx, ""); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("setup did not preserve caller deadline: %v", err)
			}
			_ = adapter.Close()
		})
	}
}

func TestCodexSteer(t *testing.T) {
	adapter, _ := NewCodex(nativeProfile(t, "native-codex"), t.TempDir(), newNativeSink().emit)
	t.Cleanup(func() { _ = adapter.Close() })
	ctx := nativeContext(t)
	if _, _, err := adapter.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	c := adapter.(*Codex)
	prompt := PromptInput{Text: "follow up", Attachments: []PromptAttachment{{MediaType: "image/png", Path: "test.png"}}}
	if err := c.Steer(ctx, prompt); !errors.Is(err, errNoActiveNativeTurn) {
		t.Fatal(err)
	}
	done, err := c.StartPrompt(ctx, "hold")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Steer(ctx, prompt); err != nil {
		t.Fatal(err)
	}
	if err := c.Interrupt(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestNativeSubmissionBarrierAllowsImmediateInterrupt(t *testing.T) {
	for _, test := range []struct {
		name, text string
		newAdapter func(HarnessConfig, string, Emit) (Adapter, error)
	}{{"native-codex", "hold", NewCodex}, {"native-pi", "retry", NewPi}} {
		t.Run(test.name, func(t *testing.T) {
			adapter, _ := test.newAdapter(nativeProfile(t, test.name), t.TempDir(), newNativeSink().emit)
			t.Cleanup(func() { _ = adapter.Close() })
			ctx := nativeContext(t)
			if _, _, err := adapter.Open(ctx, ""); err != nil {
				t.Fatal(err)
			}
			completion, err := adapter.StartPrompt(ctx, test.text)
			if err != nil {
				t.Fatal(err)
			}
			// No sleep or streamed-text wait: start returning is the barrier.
			if err = adapter.Interrupt(ctx); err != nil {
				t.Fatalf("immediate interrupt raced native submission: %v", err)
			}
			select {
			case err = <-completion:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("native run did not settle after immediate interrupt")
			}
		})
	}
}

// This test binary is an explicit deterministic protocol peer, never a provider.
func TestNativeProtocolPeer(t *testing.T) {
	mode := os.Args[len(os.Args)-1]
	if mode != "native-codex" && mode != "native-pi" && mode != "native-stall" {
		return
	}
	writer := bufio.NewWriter(os.Stdout)
	send := func(value map[string]any) {
		data, err := json.Marshal(value)
		if err != nil {
			os.Exit(10)
		}
		_, _ = writer.Write(append(data, '\n'))
		_ = writer.Flush()
	}
	reply := func(id any, result any) { send(map[string]any{"jsonrpc": "2.0", "id": id, "result": result}) }
	notify := func(method string, params map[string]any) { send(map[string]any{"method": method, "params": params}) }
	piReply := func(request map[string]any, data any, err error) {
		response := map[string]any{"type": "response", "id": request["id"], "command": request["type"], "success": err == nil}
		if data != nil {
			response["data"] = data
		}
		if err != nil {
			response["error"] = err.Error()
		}
		send(response)
	}
	nativeID := "thread-native"
	turnID := ""
	sequence := 0
	permissionPending := false
	piFile := ""
	cwd, err := os.Getwd()
	if err != nil {
		os.Exit(11)
	}
	piFile = filepath.Join(cwd, "native-session.jsonl")
	complete := func(status string) {
		turn := map[string]any{"id": turnID, "status": status}
		if status == "failed" {
			turn["error"] = map[string]any{"message": "provider unavailable"}
		}
		notify("turn/completed", map[string]any{"threadId": nativeID, "turn": turn})
	}
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		if mode == "native-stall" {
			continue
		}
		var request map[string]any
		if json.Unmarshal(scanner.Bytes(), &request) != nil {
			os.Exit(12)
		}
		if mode == "native-codex" {
			method := stringValue(request, "method")
			params := objectValue(request, "params")
			if method == "" && permissionPending {
				decision := stringValue(objectValue(request, "result"), "decision")
				if decision != "accept" {
					os.Exit(13)
				}
				permissionPending = false
				notify("item/agentMessage/delta", map[string]any{"threadId": nativeID, "delta": "approved"})
				complete("completed")
				continue
			}
			switch method {
			case "initialize":
				if stringValue(objectValue(params, "clientInfo"), "name") == "" {
					os.Exit(14)
				}
				reply(request["id"], map[string]any{"userAgent": "fake"})
			case "initialized":
			case "thread/read":
				reply(request["id"], map[string]any{"thread": map[string]any{"id": stringValue(params, "threadId"), "cwd": cwd}})
			case "thread/start", "thread/resume":
				if method == "thread/resume" {
					nativeID = stringValue(params, "threadId")
				}
				thread := map[string]any{"id": nativeID, "cwd": cwd}
				if method == "thread/resume" {
					thread["turns"] = []any{map[string]any{"items": []any{map[string]any{"type": "agentMessage", "text": "saved Codex history"}}}}
				}
				reply(request["id"], map[string]any{"thread": thread})
			case "turn/start":
				if stringValue(params, "threadId") != nativeID {
					os.Exit(15)
				}
				sequence++
				turnID = fmt.Sprintf("turn-%d", sequence)
				input, _ := params["input"].([]any)
				text := ""
				if len(input) > 0 {
					part, _ := input[0].(map[string]any)
					text = stringValue(part, "text")
				}
				if text == "early" {
					complete("completed")
					reply(request["id"], map[string]any{"turn": map[string]any{"id": turnID}})
					continue
				}
				if text == "exit" {
					os.Exit(17)
				}
				reply(request["id"], map[string]any{"turn": map[string]any{"id": turnID}})
				if text == "permission" {
					permissionPending = true
					send(map[string]any{"id": "native-approval", "method": "item/commandExecution/requestApproval", "params": map[string]any{"threadId": nativeID, "turnId": turnID, "command": "test command", "availableDecisions": []any{"accept", "decline"}}})
					continue
				}
				if text == "hold" {
					notify("item/started", map[string]any{"threadId": nativeID, "item": map[string]any{"type": "commandExecution", "id": "tool-hold"}})
					continue
				}
				if text == "failure" {
					complete("failed")
					continue
				}
				notify("item/agentMessage/delta", map[string]any{"threadId": nativeID, "delta": "echo:" + text})
				complete("completed")
			case "turn/steer":
				input := arrayValue(params, "input")
				if stringValue(params, "threadId") != nativeID || stringValue(params, "expectedTurnId") != turnID ||
					len(input) != 2 || stringValue(input[0].(map[string]any), "text") != "follow up" ||
					stringValue(input[1].(map[string]any), "path") != "test.png" {
					os.Exit(18)
				}
				reply(request["id"], map[string]any{})
			case "turn/interrupt":
				if stringValue(params, "turnId") != turnID {
					os.Exit(16)
				}
				reply(request["id"], map[string]any{})
				complete("interrupted")
			default:
				reply(request["id"], map[string]any{})
			}
			continue
		}
		switch stringValue(request, "type") {
		case "new_session":
			piReply(request, map[string]any{"cancelled": false}, nil)
		case "switch_session":
			piFile = stringValue(request, "sessionPath")
			piReply(request, map[string]any{"cancelled": false}, nil)
		case "get_state":
			piReply(request, map[string]any{"sessionFile": piFile, "sessionId": "native-pi-id", "isStreaming": false, "isCompacting": false}, nil)
		case "get_messages":
			piReply(request, map[string]any{"messages": []any{map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "saved Pi history"}}}}}, nil)
		case "prompt":
			text := stringValue(request, "message")
			if text == "exit" {
				os.Exit(18)
			}
			if text == "reject" {
				piReply(request, nil, errors.New("prompt rejected"))
				continue
			}
			if text == "handled" {
				piReply(request, map[string]any{"disposition": "handled"}, nil)
				continue
			}
			if text != "early" {
				piReply(request, map[string]any{"disposition": "started"}, nil)
			}
			send(map[string]any{"type": "message_update", "assistantMessageEvent": map[string]any{"type": "text_delta", "delta": "echo:" + text}})
			if text == "retry" {
				send(map[string]any{"type": "agent_end", "willRetry": true})
				send(map[string]any{"type": "tool_execution_start", "toolName": "retry checkpoint"})
				continue
			}
			if text == "failure" {
				send(map[string]any{"type": "message_end", "message": map[string]any{"role": "assistant", "stopReason": "error", "errorMessage": "provider unavailable"}})
			}
			send(map[string]any{"type": "agent_settled", "aborted": false})
			if text == "early" {
				piReply(request, map[string]any{"disposition": "started"}, nil)
			}
		case "abort":
			send(map[string]any{"type": "agent_settled", "aborted": true})
			piReply(request, nil, nil)
		default:
			piReply(request, nil, fmt.Errorf("unsupported command %s", stringValue(request, "type")))
		}
	}
	os.Exit(0)
}
