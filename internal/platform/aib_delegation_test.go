package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAIBM2SessionCommands(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("AIB_SESSION_TOKEN", "asess_"+strings.Repeat("b", 32))
	var method, path string
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.RequestURI()
		body = nil
		if r.Header.Get("Authorization") != "Bearer "+os.Getenv("AIB_SESSION_TOKEN") {
			t.Error("missing token")
		}
		if r.Method == "POST" {
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if r.Header.Get("Idempotency-Key") == "" {
				t.Error("missing idempotency key")
			}
		}
		io.WriteString(w, `{"ok":true,"machineName":"worker-two","routedCrossMachine":true}`)
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	promptFile := filepath.Join(home, "prompt.txt")
	if err := os.WriteFile(promptFile, []byte("Task from file"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args         []string
		method, path string
		want         map[string]any
	}{
		{[]string{"targets"}, "GET", "/api/v1/runtime/targets", nil},
		{[]string{"targets", "--machine", "machine_two", "--inspect", "pi", "--format", "json"}, "GET", "/api/v1/runtime/targets?inspectHarnessId=pi&machineId=machine_two", nil},
		{[]string{"start", "--harness", "pi", "--prompt", "Build it", "--task-key", "build-check"}, "POST", "/api/v1/runtime/sessions/start", map[string]any{"harnessId": "pi", "prompt": "Build it", "watch": true, "taskKey": "build-check"}},
		{[]string{"start", "--harness", "pi", "--prompt-file", promptFile, "--machine", "machine_two", "--model", "real-model", "--cwd", "/work/project", "--title", "Review", "--option", "thinking=high", "--option", "mode=review", "--watch=false"}, "POST", "/api/v1/runtime/sessions/start", map[string]any{"prompt": "Task from file", "watch": false, "modelId": "real-model", "cwd": "/work/project", "title": "Review"}},
		{[]string{"start", "--harness", "pi", "--prompt-file", "-"}, "POST", "/api/v1/runtime/sessions/start", map[string]any{"prompt": "stdin prompt"}},
		{[]string{"watch", "session_child"}, "POST", "/api/v1/runtime/sessions/session_child/watch", nil},
		{[]string{"wait", "session_child"}, "POST", "/api/v1/runtime/sessions/session_child/wait", map[string]any{"timeoutMs": float64(20000)}},
		{[]string{"wait", "session_child", "--timeout", "60s"}, "POST", "/api/v1/runtime/sessions/session_child/wait", map[string]any{"timeoutMs": float64(60000)}},
		{[]string{"answer", "session_child", "--request", "req_one", "--option", "allow"}, "POST", "/api/v1/runtime/sessions/session_child/answer", map[string]any{"requestId": "req_one", "optionId": "allow"}},
		{[]string{"cancel", "session_child", "--format", "json"}, "POST", "/api/v1/runtime/sessions/session_child/cancel", nil},
	} {
		var out bytes.Buffer
		if err := RunAIB(context.Background(), append([]string{"session"}, tc.args...), strings.NewReader("stdin prompt"), &out); err != nil {
			t.Fatal(tc.args, err)
		}
		if method != tc.method || path != tc.path || !strings.Contains(out.String(), "worker-two") {
			t.Fatal(tc.args, method, path, out.String())
		}
		for key, value := range tc.want {
			if body[key] != value {
				t.Fatal(tc.args, key, body)
			}
		}
		if tc.args[0] == "start" && body["title"] == "Review" {
			options := body["configOptions"].(map[string]any)
			if options["thinking"] != "high" || options["mode"] != "review" {
				t.Fatal(options)
			}
		}
	}
	client, err := newAIBClient(aibCredentials{Endpoint: server.URL, Token: "token"})
	if err != nil || client.http.Timeout <= 60*time.Second {
		t.Fatal("HTTP timeout cannot accommodate wait", err)
	}
}

func TestAIBM2HelpAndValidation(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("AIB_SESSION_TOKEN", "")
	for _, action := range []string{"targets", "start", "watch", "wait", "answer", "cancel"} {
		var out bytes.Buffer
		if err := RunAIB(context.Background(), []string{"session", action, "--help"}, strings.NewReader(""), &out); err != nil || !strings.Contains(out.String(), "Usage:") || !strings.Contains(out.String(), "-format") {
			t.Fatal(action, err, out.String())
		}
	}
	for _, args := range [][]string{
		{"start", "--harness", "codex"},
		{"start", "--harness", "codex", "--prompt", "x", "--prompt-file", "-"},
		{"start", "--prompt", "x"},
		{"start", "--harness", "codex", "--prompt", " "},
		{"start", "--harness", "codex", "--prompt", "x", "--option", "invalid"},
		{"wait", "session_x", "--timeout", "61s"},
		{"wait", "session_x", "--timeout", "-1s"},
		{"watch", "../escape"},
		{"answer", "session_x", "--request", "req"},
		{"cancel", "session_x", "--format", "xml"},
	} {
		err := RunAIB(context.Background(), append([]string{"session"}, args...), strings.NewReader(""), io.Discard)
		if err == nil || strings.Contains(err.Error(), "sign in") {
			t.Fatal("invalid input reached credential loading", args, err)
		}
	}
}
