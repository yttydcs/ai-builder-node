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

func TestAIBSkillListAndPull(t *testing.T) {
	archive, hash := buildTestSkillTarGz(t, map[string]struct {
		content string
		mode    int64
	}{
		"SKILL.md": {"# CLI Skill", 0644}, "scripts/check.sh": {"echo ok", 0755},
	})
	token := "asess_" + strings.Repeat("1", 32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("expected read-only request with session credentials")
			http.Error(w, "Unauthorized", 401)
			return
		}
		switch r.URL.Path {
		case "/api/v1/runtime/skills":
			_, _ = w.Write([]byte(`{"skills":[{"id":"resource_skill","slug":"cli-skill","name":"CLI Skill","description":"Test","scope":"project","fileCount":2,"hasScripts":true}]}`))
		case "/api/v1/runtime/skills/cli-skill/archive", "/api/v1/runtime/skills/resource_skill/archive":
			w.Header().Set("Content-Type", "application/gzip")
			w.Header().Set("X-Cloud-Skill-Hash", hash)
			_, _ = w.Write(archive)
		case "/api/v1/runtime/skills/bad-hash/archive":
			w.Header().Set("X-Cloud-Skill-Hash", strings.Repeat("0", 64))
			_, _ = w.Write(archive)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("AIB_SESSION_TOKEN", token)
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	private := t.TempDir()
	t.Setenv("AIB_SKILL_CACHE_DIR", private)

	var out bytes.Buffer
	run := func(args ...string) error {
		out.Reset()
		return RunAIB(context.Background(), append([]string{"skill"}, args...), strings.NewReader(""), &out)
	}
	if err := run("list", "--format", "json"); err != nil || !strings.Contains(out.String(), "resource_skill") {
		t.Fatalf("list: %v %s", err, &out)
	}
	checkOutput := func(want string) string {
		t.Helper()
		var result struct {
			Path  string               `json:"path"`
			Files []CloudSkillFileMeta `json:"files"`
		}
		if err := json.Unmarshal(out.Bytes(), &result); err != nil || len(result.Files) != 2 {
			t.Fatalf("pull output: %v %s", err, &out)
		}
		if want != "" && result.Path != want {
			t.Fatalf("pull path: got %q, want %q", result.Path, want)
		}
		if raw, err := os.ReadFile(filepath.Join(result.Path, "scripts", "check.sh")); err != nil || string(raw) != "echo ok" {
			t.Fatalf("missing pulled script: %q %v", raw, err)
		}
		return result.Path
	}
	if err := run("pull", "cli-skill"); err != nil {
		t.Fatal(err)
	}
	if dir := checkOutput(""); filepath.Dir(dir) != filepath.Join(private, "pulls") {
		t.Fatalf("default extraction escaped Node-private storage: %s", dir)
	}
	dest := filepath.Join(t.TempDir(), "requested")
	if err := run("pull", "resource_skill", "--dest", dest); err != nil {
		t.Fatal(err)
	}
	checkOutput(dest)
	if err := run("pull", "resource_skill", "--dest", dest); err == nil {
		t.Fatal("pull overwrote an existing destination")
	}
	badDest := filepath.Join(filepath.Dir(dest), "bad")
	if err := run("pull", "bad-hash", "--dest", badDest); err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("invalid hash accepted: %v", err)
	}
	if _, err := os.Stat(badDest); !os.IsNotExist(err) {
		t.Fatal("hash failure created a destination")
	}
	if err := run("pull", "../other"); err == nil {
		t.Fatal("invalid selector accepted")
	}
	if err := run("pull", "unavailable"); err == nil || !strings.Contains(err.Error(), "HTTP 404") {
		t.Fatalf("unauthorized or missing skill accepted: %v", err)
	}
}
