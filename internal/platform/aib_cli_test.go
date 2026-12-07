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
func TestAIBMemoryPhaseOneRequests(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "asess_example")
	t.Setenv("AIB_PROJECT_ID", "project_example")
	type request struct {
		method, path string
		body         map[string]any
	}
	requests := make(chan request, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := request{method: r.Method, path: r.URL.RequestURI()}
		if r.Method == "POST" {
			if err := json.NewDecoder(r.Body).Decode(&got.body); err != nil {
				t.Error(err)
			}
		}
		requests <- got
		switch r.URL.Path {
		case "/api/v1/memory/tree":
			io.WriteString(w, `{"nodes":[{"id":"mem_root","title":"Root","summary":"Root hint","pinned":true,"childCount":1,"linkCount":2,"headings":[{"level":1,"text":"Start"}],"children":[{"id":"mem_child","title":"Child","children":[]}]}],"totalMatched":2,"truncated":false}`)
		case "/api/v1/memory/items/mem_child":
			item := `{"item":{"id":"mem_child","title":"Child","content":"## Deploy & verify\nSteps\u001b[31m","ancestors":[{"id":"mem_root","title":"Root"}],"children":[{"id":"mem_leaf","title":"Leaf"}],"links":[{"kind":"table","targetId":"tbl_example","label":"Examples"}],"backlinks":[{"id":"mem_source","title":"Source"}]}`
			if r.URL.Query().Has("section") {
				item += `,"section":"Deploy & verify","sectionMatched":true`
			}
			io.WriteString(w, item+"}")
		default:
			io.WriteString(w, `{"ok":true}`)
		}
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)

	run := func(method, path string, args ...string) (string, map[string]any) {
		t.Helper()
		var out bytes.Buffer
		if err := RunAIB(context.Background(), append([]string{"memory"}, args...), strings.NewReader("Example body"), &out); err != nil {
			t.Fatal(args, err)
		}
		select {
		case got := <-requests:
			if got.method != method || got.path != path {
				t.Fatalf("%v sent %s %s, want %s %s", args, got.method, got.path, method, path)
			}
			return out.String(), got.body
		default:
			t.Fatalf("%v made no request", args)
			return "", nil
		}
	}
	out, _ := run("GET", "/api/v1/memory/tree?depth=2&includeGlobal=false&includeHeadings=true&libraryId=memlib_example&rootId=mem_root&tag=test", "tree", "--library", "memlib_example", "--root", "mem_root", "--depth", "2", "--tag", "test", "--headings")
	if out != "mem_root Root \u2605 [children:1] [links:2]  Root hint\n  # Start\n  mem_child Child [children:0] [links:0]\n" {
		t.Fatal(out)
	}
	out, _ = run("GET", "/api/v1/memory/tree?includeGlobal=true", "tree", "--global", "--format", "json")
	if !json.Valid([]byte(out)) || !strings.Contains(out, `"children"`) {
		t.Fatal(out)
	}
	_, body := run("POST", "/api/v1/memory/search", "search", "--query", "Example", "--subtree", "mem_root", "--expand-links", "1")
	if body["subtreeId"] != "mem_root" || body["expandLinks"] != float64(1) || body["projectId"] != "project_example" {
		t.Fatal(body)
	}
	assertCompactRead := func(out string) map[string]any {
		t.Helper()
		var response map[string]any
		if err := json.Unmarshal([]byte(out), &response); err != nil || strings.Count(out, "\n") != 1 || strings.ContainsRune(out, '\x1b') {
			t.Fatalf("expected compact JSON with escaped controls, got %q", out)
		}
		item := response["item"].(map[string]any)
		if item["content"] != "## Deploy & verify\nSteps\x1b[31m" {
			t.Fatalf("unexpected content: %q", item["content"])
		}
		for field, id := range map[string]string{"ancestors": "mem_root", "children": "mem_leaf", "backlinks": "mem_source"} {
			if refs, ok := item[field].([]any); !ok || len(refs) != 1 || refs[0].(map[string]any)["id"] != id {
				t.Fatalf("missing %s in %q", field, out)
			}
		}
		if links, ok := item["links"].([]any); !ok || len(links) != 1 || links[0].(map[string]any)["targetId"] != "tbl_example" {
			t.Fatalf("missing link in %q", out)
		}
		return response
	}
	out, _ = run("GET", "/api/v1/memory/items/mem_child", "read", "mem_child")
	assertCompactRead(out)
	out, _ = run("GET", "/api/v1/memory/items/mem_child?section=Deploy+%26+verify", "read", "mem_child", "--section", "Deploy & verify", "--format", "compact")
	if response := assertCompactRead(out); response["sectionMatched"] != true || response["section"] != "Deploy & verify" {
		t.Fatal(response)
	}
	save := []string{"save", "--id", "mem_child", "--expected-version", "2", "--title", "Example", "--summary", "Hint", "--content-file", "-"}
	_, body = run("POST", "/api/v1/memory/items/mem_child", save...)
	for _, key := range []string{"parentId", "aliases", "sortOrder"} {
		if _, present := body[key]; present {
			t.Fatal("unset flag altered update", body)
		}
	}
	_, body = run("POST", "/api/v1/memory/items/mem_child", append(save, "--parent", "mem_root", "--aliases", "alpha,beta", "--order", "-2")...)
	aliases, ok := body["aliases"].([]any)
	if body["parentId"] != "mem_root" || body["sortOrder"] != float64(-2) || !ok || len(aliases) != 2 || aliases[0] != "alpha" || aliases[1] != "beta" {
		t.Fatal(body)
	}
	_, body = run("POST", "/api/v1/memory/items/mem_child", append(save, "--clear-parent", "--aliases", "", "--order", "0")...)
	aliases, ok = body["aliases"].([]any)
	if body["parentId"] != "" || body["sortOrder"] != float64(0) || !ok || len(aliases) != 0 {
		t.Fatal(body)
	}
	_, body = run("POST", "/api/v1/memory/items/mem_child/delete", "archive", "mem_child", "--expected-version", "3")
	if body["expectedVersion"] != float64(3) || len(body) != 1 {
		t.Fatal(body)
	}
	_, body = run("POST", "/api/v1/memory/items/mem_child/delete", "archive", "mem_child", "--expected-version", "4", "--permanent")
	if body["expectedVersion"] != float64(4) || body["permanent"] != true {
		t.Fatal(body)
	}
	for _, args := range [][]string{
		{"tree", "--depth", "0"}, {"tree", "--root", "tbl_example"}, {"tree", "--global", "--project", "project_example"},
		{"search", "--query", "Example", "--expand-links", "2"}, {"search", "--query", "Example", "--subtree", "../example"},
		{"archive", "mem_child"}, {"archive", "tbl_example", "--expected-version", "1"},
		append(save, "--parent", "mem_root", "--clear-parent"),
		append(save, "--parent", ""),
	} {
		if err := RunAIB(context.Background(), append([]string{"memory"}, args...), strings.NewReader("Example body"), io.Discard); err == nil {
			t.Fatalf("accepted invalid flags: %v", args)
		}
	}
	if len(requests) != 0 {
		t.Fatal("invalid arguments sent requests")
	}
}

func TestAIBMemoryTreeEscapesTerminalControls(t *testing.T) {
	raw := json.RawMessage(`{"nodes":[{"id":"mem_root\u0007","title":"Title\u001b[31m","summary":"Summary\u009b2J\nnext\tfield","headings":[{"level":1,"text":"Résumé\u007f\u001b]52;example"}],"children":[]}],"totalMatched":1}`)
	var out bytes.Buffer
	if err := printAIBMemoryTree(&out, raw, true); err != nil {
		t.Fatal(err)
	}
	want := "mem_root\\a Title\\x1b[31m [children:0] [links:0]  Summary\\u009b2J\\nnext\\tfield\n  # Résumé\\x7f\\x1b]52;example\n"
	if out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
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
