package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAIBMemorySourcesReadAndSave(t *testing.T) {
	var lastMethod, lastPath string
	var lastBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastPath = r.URL.RequestURI()
		lastBody = nil
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&lastBody)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"item":{"id":"mem_abc123","title":"T","version":1,"sourceCount":2}}`))
	}))
	defer server.Close()

	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	t.Setenv("AIB_SESSION_TOKEN", "asess_"+strings.Repeat("a", 32))
	t.Setenv("AIB_PROJECT_ID", "project_1")

	// 1. Default memory read must NOT pass includeSources.
	var out bytes.Buffer
	if err := RunAIB(context.Background(), []string{"memory", "read", "mem_abc123"}, strings.NewReader(""), &out); err != nil {
		t.Fatalf("default read failed: %v", err)
	}
	if lastMethod != "GET" || lastPath != "/api/v1/memory/items/mem_abc123" {
		t.Fatalf("unexpected default read request: %s %s", lastMethod, lastPath)
	}

	// 2. memory read --with-sources --section intro passes both query params.
	out.Reset()
	if err := RunAIB(context.Background(), []string{"memory", "read", "mem_abc123", "--with-sources", "--section", "intro"}, strings.NewReader(""), &out); err != nil {
		t.Fatalf("with-sources read failed: %v", err)
	}
	if lastPath != "/api/v1/memory/items/mem_abc123?includeSources=true&section=intro" {
		t.Fatalf("unexpected with-sources read path: %s", lastPath)
	}

	// 3. memory save with repeatable --source (including Windows drive path & URL).
	dir := t.TempDir()
	bodyFile := filepath.Join(dir, "body.md")
	if err := os.WriteFile(bodyFile, []byte("# Hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	err := RunAIB(context.Background(), []string{
		"memory", "save",
		"--title", "Demo",
		"--summary", "Demo summary",
		"--content-file", bodyFile,
		"--source", "code:repo/server/internal/foo|核心模块",
		"--source", "doc:D:/project/monkeys/docs/specs/foo.md",
		"--source", "url:https://example.com/spec|外部规范",
	}, strings.NewReader(""), &out)
	if err != nil {
		t.Fatalf("save with sources failed: %v", err)
	}
	rawSources, ok := lastBody["sources"].([]any)
	if !ok || len(rawSources) != 3 {
		t.Fatalf("expected 3 sources in payload, got %#v", lastBody["sources"])
	}
	s0 := rawSources[0].(map[string]any)
	s1 := rawSources[1].(map[string]any)
	s2 := rawSources[2].(map[string]any)
	if s0["kind"] != "code" || s0["path"] != "repo/server/internal/foo" || s0["label"] != "核心模块" {
		t.Fatalf("unexpected s0: %#v", s0)
	}
	if s1["kind"] != "doc" || s1["path"] != "D:/project/monkeys/docs/specs/foo.md" {
		t.Fatalf("unexpected s1: %#v", s1)
	}
	if s2["kind"] != "url" || s2["path"] != "https://example.com/spec" || s2["label"] != "外部规范" {
		t.Fatalf("unexpected s2: %#v", s2)
	}

	// 4. --clear-sources sends empty array.
	out.Reset()
	err = RunAIB(context.Background(), []string{
		"memory", "save",
		"--id", "mem_abc123", "--expected-version", "1",
		"--title", "Demo", "--summary", "Demo summary",
		"--content-file", bodyFile, "--clear-sources",
	}, strings.NewReader(""), &out)
	if err != nil {
		t.Fatalf("save --clear-sources failed: %v", err)
	}
	cleared, ok := lastBody["sources"].([]any)
	if !ok || len(cleared) != 0 {
		t.Fatalf("expected empty sources array, got %#v", lastBody["sources"])
	}
}
