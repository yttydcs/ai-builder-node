package platform

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestGitRemoteHostAndCredentialSelection(t *testing.T) {
	cases := []struct {
		remote   string
		hostPort string
		hostname string
	}{
		{"https://Github.example.test/example-org/design.git", "github.example.test", "github.example.test"},
		{"https://gitlab.example.test:20443/example-org/server.git", "gitlab.example.test:20443", "gitlab.example.test"},
		{"ssh://git@git.example.test:20022/example-org/studio.git", "git.example.test:20022", "git.example.test"},
		{"git@Github.example.test:example-org/private-docs.git", "github.example.test", "github.example.test"},
		{"/tmp/local-repo", "", ""},
		{"file:///tmp/local-repo", "", ""},
	}
	for _, tc := range cases {
		hp, hn := gitRemoteHost(tc.remote)
		if hp != tc.hostPort || hn != tc.hostname {
			t.Fatalf("gitRemoteHost(%q) = (%q, %q), want (%q, %q)", tc.remote, hp, hn, tc.hostPort, tc.hostname)
		}
	}

	creds, err := parseGitCredentials(map[string]any{
		"gitCredential": map[string]any{"type": "api_key", "username": "def", "secret": "DEF_SECRET"},
		"gitCredentials": map[string]any{
			"Github.example.test":       map[string]any{"type": "api_key", "username": "gh", "secret": "GH_SECRET"},
			"gitlab.example.test":       map[string]any{"type": "password", "username": "gl-bare", "secret": "GL_BARE_SECRET"},
			"gitlab.example.test:20443": map[string]any{"type": "password", "username": "gl-port", "secret": "GL_PORT_SECRET"},
		},
	})
	if err != nil {
		t.Fatalf("parseGitCredentials: %v", err)
	}

	if got := creds.forRemote("https://github.example.test/example-org/private-docs.git"); got.Secret != "GH_SECRET" {
		t.Fatalf("github secret = %q, want GH_SECRET", got.Secret)
	}
	if got := creds.forRemote("https://gitlab.example.test:20443/example-org/server.git"); got.Secret != "GL_PORT_SECRET" {
		t.Fatalf("host:port secret = %q, want GL_PORT_SECRET", got.Secret)
	}
	if got := creds.forRemote("https://gitlab.example.test/example-org/agent.git"); got.Secret != "GL_BARE_SECRET" {
		t.Fatalf("bare host secret = %q, want GL_BARE_SECRET", got.Secret)
	}
	if got := creds.forRemote("https://gitlab.example.test:8443/example-org/other.git"); got.Secret != "GL_BARE_SECRET" {
		t.Fatalf("unmatched port should fall back to bare host, got %q", got.Secret)
	}
	if got := creds.forRemote("https://other.example.test/org/repo.git"); got.Secret != "DEF_SECRET" {
		t.Fatalf("unknown host should fall back to default, got %q", got.Secret)
	}
}

func TestGitAuthPoolIsolationAndCleanup(t *testing.T) {
	pool := newGitAuthPool(gitCredentialSet{
		Default: gitCredential{Type: "api_key", Username: "def", Secret: "DEF_SECRET"},
		ByHost: map[string]gitCredential{
			"github.example.test": {Type: "api_key", Username: "gh", Secret: "GH_SECRET"},
			"git.example.test":    {Type: "password", Username: "gl", Secret: "GL_SECRET"},
		},
	})

	t.Cleanup(pool.close)
	originFor := func(remote string) string {
		t.Helper()
		env, err := pool.envFor(remote)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range env {
			if strings.Contains(entry, "AIB_GIT_SECRET") || strings.Contains(entry, "GH_SECRET") || strings.Contains(entry, "GL_SECRET") {
				t.Fatal("bootstrap secret in a Git environment")
			}
			if key, ok := strings.CutPrefix(entry, "GIT_CONFIG_KEY_0=url."); ok {
				return strings.TrimSuffix(key, ".insteadOf")
			}
		}
		t.Fatal("missing Git bootstrap proxy")
		return ""
	}
	gh := originFor("https://github.example.test/example-org/docs.git")
	gl := originFor("https://git.example.test/example-org/server.git")
	if gh == gl || originFor("https://github.example.test/example-org/docs.git") != gh {
		t.Fatal("per-remote bootstrap relay is not isolated or reused")
	}
	pool.close()
	if response, err := http.Get(gh); err == nil {
		response.Body.Close()
		t.Fatal("bootstrap relay was retained after cleanup")
	}

	if got := managedSyncTimeout(0); got != 2*time.Minute {
		t.Fatalf("timeout(0) = %v", got)
	}
	if got := managedSyncTimeout(24); got != 14*time.Minute {
		t.Fatalf("timeout(24) = %v", got)
	}
	if got := managedSyncTimeout(100); got != 15*time.Minute {
		t.Fatalf("timeout(100) = %v, want 15m cap", got)
	}
	if got := workspaceCommandTimeout(Command{Type: "workspace_diff"}); got != 90*time.Second {
		t.Fatalf("workspace_diff timeout = %v, want 90s", got)
	}
	subrepos := make([]repoEntry, 24)
	for i := range subrepos {
		subrepos[i] = repoEntry{RelPath: fmt.Sprintf("repo/r%d", i), RemoteURL: fmt.Sprintf("https://example.test/r%d.git", i)}
	}
	if got := workspaceCommandTimeout(Command{Type: "workspace_prepare", Payload: map[string]any{"repoManifest": repoManifest{Subrepos: subrepos}}}); got != 14*time.Minute {
		t.Fatalf("workspace_prepare(24) timeout = %v, want 14m", got)
	}
}
