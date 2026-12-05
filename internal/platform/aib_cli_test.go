package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestAIBCLIHelpAndRuntimeSubcommands(t *testing.T) {
	// Runtime endpoints follow the Node's existing HTTPS/allowInsecureHTTP policy;
	// the CLI must also work with an explicitly configured trusted LAN origin.
	if err := aibEndpoint("http://controller.lan:24000"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AIB_SESSION_TOKEN", "asess_"+strings.Repeat("a", 32))
	t.Setenv("AIB_PROJECT_ID", "project_current")
	var path, method string
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, method = r.URL.RequestURI(), r.Method
		body = nil
		if r.Header.Get("Authorization") != "Bearer "+os.Getenv("AIB_SESSION_TOKEN") {
			t.Error("missing runtime token")
		}
		if r.Method == "POST" {
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"ok":true}`)
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	for _, tc := range []struct {
		args         []string
		path, method string
	}{
		{[]string{"status"}, "/api/v1/runtime/status", "GET"},
		{[]string{"session", "read", "session_x", "--view", "result"}, "/api/v1/runtime/sessions/session_x/read?full=false&view=result", "GET"},
		{[]string{"session", "read", "session_x", "--view", "turns", "--from", "1", "--to", "3"}, "/api/v1/runtime/sessions/session_x/read?from=1&full=false&to=3&view=turns", "GET"},
		{[]string{"session", "read", "session_x", "--from", "2", "--to", "4", "--full", "--format", "json"}, "/api/v1/runtime/sessions/session_x/read?from=2&full=true&to=4", "GET"},
		{[]string{"session", "send", "session_x", "--message", "hello"}, "/api/v1/runtime/sessions/session_x/send", "POST"},
		{[]string{"memory", "index"}, "/api/v1/memory/index?includeGlobal=false&projectId=project_current", "GET"},
		{[]string{"memory", "index", "--global"}, "/api/v1/memory/index?includeGlobal=true", "GET"},
		{[]string{"memory", "search", "--query", "workspace"}, "/api/v1/memory/search", "POST"},
		{[]string{"memory", "read", "mem_x"}, "/api/v1/memory/items/mem_x", "GET"},
		{[]string{"memory", "save", "--title", "Title", "--summary", "Hint", "--content-file", "-"}, "/api/v1/memory/items", "POST"},
		{[]string{"memory", "save", "--id", "mem_x", "--expected-version", "3", "--title", "Title", "--summary", "Hint", "--content-file", "-"}, "/api/v1/memory/items/mem_x", "POST"},
	} {
		var out bytes.Buffer
		if err := RunAIB(context.Background(), tc.args, strings.NewReader("body"), &out); err != nil {
			t.Fatal(tc.args, err)
		}
		if path != tc.path || method != tc.method {
			t.Fatal(tc.args, path, method)
		}
		if tc.args[0] == "memory" && (tc.args[1] == "search" || tc.args[1] == "save") && body["projectId"] != "project_current" {
			t.Fatal("missing default project", body)
		}
	}
	t.Setenv("AIB_SESSION_TOKEN", "")
	for _, args := range [][]string{{"--help"}, {"session", "send", "--help"}, {"memory", "save", "--help"}, {"auth", "login", "--help"}} {
		var out bytes.Buffer
		if err := RunAIB(context.Background(), args, strings.NewReader(""), &out); err != nil || out.Len() == 0 {
			t.Fatal(args, err)
		}
	}
	for _, args := range [][]string{{"status", "--format", "xml"}, {"session", "read", "../x"}, {"session", "read", "session_x", "--view", "bogus"}, {"memory", "bogus"}} {
		if err := RunAIB(context.Background(), args, strings.NewReader(""), io.Discard); err == nil {
			t.Fatal("accepted invalid command", args)
		}
	}
}
func TestAIBAuthPrivateCredentialsAndLogout(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("AIB_SESSION_TOKEN", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/auth/login" {
			if r.Header.Get("X-AIBuilder-Request") != "1" || r.Header.Get("Origin") == "" {
				t.Error("missing login origin/header")
			}
			http.SetCookie(w, &http.Cookie{Name: "ai_builder_session", Value: strings.Repeat("c", 32)})
			io.WriteString(w, `{"csrfToken":"csrf"}`)
			return
		}
		io.WriteString(w, `{"ok":true}`)
	}))
	defer server.Close()
	if err := RunAIB(context.Background(), []string{"auth", "login", "--endpoint", server.URL, "--email", "test@example.test", "--password-stdin"}, strings.NewReader("password\n"), io.Discard); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(home, ".aib", "credentials.json")
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatal(info.Mode())
	}
	if err := checkPrivateFile(p, info); err != nil {
		t.Fatal(err)
	}
	if err := RunAIB(context.Background(), []string{"auth", "status"}, strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := RunAIB(context.Background(), []string{"auth", "logout"}, strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Fatal("credentials remain", err)
	}
}
func TestAIBSkillProvisionPreservesEditsAndUpgrades(t *testing.T) {
	s, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), "http://localhost")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p := filepath.Join(t.TempDir(), "skills", "ai-builder", "SKILL.md")
	if err := s.provisionBuiltinSkill(p); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(p)
	if err != nil || string(raw) != builtinAIBuilderSkill {
		t.Fatal(err, string(raw))
	}
	if err := os.WriteFile(p, []byte("user edited"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.provisionBuiltinSkill(p); err != nil {
		t.Fatal(err)
	}
	raw, _ = os.ReadFile(p)
	if string(raw) != "user edited" {
		t.Fatal("overwrote user edits")
	}
	s.data.BuiltinSkillHashes[p] = syncHash(raw)
	if err := s.provisionBuiltinSkill(p); err != nil {
		t.Fatal(err)
	}
	raw, _ = os.ReadFile(p)
	if string(raw) != builtinAIBuilderSkill {
		t.Fatal("did not upgrade previous built-in")
	}
}

func TestAIBWireEnvironmentPeer(t *testing.T) {
	if os.Args[len(os.Args)-1] != "aib-env-peer" {
		return
	}
	values := map[string]string{}
	for _, key := range []string{"AIB_CLI_PATH", "AIB_RUNTIME_ENDPOINT", "AIB_SESSION_TOKEN", "AIB_SESSION_ID", "AIB_PROJECT_ID", "AIB_SKILL_CACHE_DIR", "PATH"} {
		values[key] = os.Getenv(key)
	}
	_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"environment": values})
	fmt.Fprintln(os.Stderr, os.Getenv("AIB_SESSION_TOKEN"))
	_, _ = io.Copy(io.Discard, os.Stdin)
	os.Exit(0)
}
func TestAIBRuntimeEnvironmentInjectionAndSecretMask(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "inherited-token-must-be-replaced")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	token := "asess_" + strings.Repeat("b", 32)
	r := &Runtime{aibPath: filepath.Join(t.TempDir(), "aib"), store: &Store{path: filepath.Join(t.TempDir(), "state.json")}}
	p, err := r.runtimeProfile(HarnessConfig{ID: "fixture", Command: exe, Args: []string{"-test.run=^TestAIBWireEnvironmentPeer$", "--", "aib-env-peer"}}, Command{SessionID: "session_env", Payload: map[string]any{"runtimeEndpoint": "http://localhost:24000", "sessionToken": token, "projectId": "project_env"}})
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan map[string]any, 1)
	w, err := StartWire(p, t.TempDir(), func(m map[string]any) { got <- m }, func(error) {})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	select {
	case event := <-got:
		values := event["environment"].(map[string]any)
		if values["AIB_SESSION_TOKEN"] != token || values["AIB_SESSION_ID"] != "session_env" || values["AIB_PROJECT_ID"] != "project_env" || values["AIB_CLI_PATH"] != r.aibPath || values["AIB_SKILL_CACHE_DIR"] != cloudSkillStoragePath(r.store.path) || !strings.HasPrefix(values["PATH"].(string), filepath.Dir(r.aibPath)+string(os.PathListSeparator)) {
			t.Fatal("runtime environment injection failed")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("environment fixture did not start")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		w.diagnosticMu.Lock()
		present := strings.Contains(w.diagnostic, token)
		w.diagnosticMu.Unlock()
		if present {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if strings.Contains(w.diagnosticError(fmt.Errorf("fixture error")).Error(), token) {
		t.Fatal("runtime token leaked from diagnostic")
	}
}
func TestAIBSkillPathsForDiscoveredHarnesses(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("PI_CODING_AGENT_DIR", filepath.Join(home, "pi"))
	s, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), "http://localhost")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r := &Runtime{store: s, discovered: map[string]Harness{}, probe: func(profiles []HarnessConfig) []Harness { return []Harness{{ID: profiles[0].ID, Available: true}} }}
	for harness, want := range map[string]string{"codex": filepath.Join(home, ".agents", "skills", "ai-builder", "SKILL.md"), "antigravity": filepath.Join(home, ".gemini", "config", "skills", "ai-builder", "SKILL.md"), "pi": filepath.Join(home, "pi", "skills", "ai-builder", "SKILL.md")} {
		got, err := builtinSkillPath(harness)
		if err != nil || got != want {
			t.Fatal(harness, got, want, err)
		}
		r.refreshProfile(HarnessConfig{ID: harness})
		raw, err := os.ReadFile(want)
		if err != nil || string(raw) != builtinAIBuilderSkill {
			t.Fatal("discovery did not provision skill", harness, err)
		}
	}
}
