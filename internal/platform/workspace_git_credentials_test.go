package platform

import (
	"os"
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
		{"https://GitHub.com/example-org/design.git", "github.com", "github.com"},
		{"https://gitlab.example.test:20443/example-org/server.git", "gitlab.example.test:20443", "gitlab.example.test"},
		{"ssh://git@git.example.test:20022/example-org/studio.git", "git.example.test:20022", "git.example.test"},
		{"git@GitHub.com:example-org/private-docs.git", "github.com", "github.com"},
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
			"GitHub.com":                map[string]any{"type": "api_key", "username": "gh", "secret": "GH_SECRET"},
			"gitlab.example.test":       map[string]any{"type": "password", "username": "gl-bare", "secret": "GL_BARE_SECRET"},
			"gitlab.example.test:20443": map[string]any{"type": "password", "username": "gl-port", "secret": "GL_PORT_SECRET"},
		},
	})
	if err != nil {
		t.Fatalf("parseGitCredentials: %v", err)
	}

	if got := creds.forRemote("https://github.com/example-org/private-docs.git"); got.Secret != "GH_SECRET" {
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
			"github.com":       {Type: "api_key", Username: "gh", Secret: "GH_SECRET"},
			"git.example.test": {Type: "password", Username: "gl", Secret: "GL_SECRET"},
		},
	})

	envVal := func(env []string, key string) string {
		prefix := key + "="
		for _, item := range env {
			if strings.HasPrefix(item, prefix) {
				return strings.TrimPrefix(item, prefix)
			}
		}
		return ""
	}

	ghEnv, err := pool.envFor("https://github.com/example-org/private-docs.git")
	if err != nil {
		t.Fatalf("gh envFor: %v", err)
	}
	glEnv, err := pool.envFor("https://git.example.test/example-org/server.git")
	if err != nil {
		t.Fatalf("gl envFor: %v", err)
	}
	ghEnv2, err := pool.envFor("https://github.com/example-org/design.git")
	if err != nil {
		t.Fatalf("gh envFor2: %v", err)
	}

	if envVal(ghEnv, "AIB_GIT_SECRET") != "GH_SECRET" || envVal(glEnv, "AIB_GIT_SECRET") != "GL_SECRET" {
		t.Fatalf("mismatched secrets: gh=%q gl=%q", envVal(ghEnv, "AIB_GIT_SECRET"), envVal(glEnv, "AIB_GIT_SECRET"))
	}
	ghAskpass := envVal(ghEnv, "GIT_ASKPASS")
	glAskpass := envVal(glEnv, "GIT_ASKPASS")
	if ghAskpass == "" || glAskpass == "" || ghAskpass == glAskpass {
		t.Fatalf("expected distinct askpass paths, got gh=%q gl=%q", ghAskpass, glAskpass)
	}
	if envVal(ghEnv2, "GIT_ASKPASS") != ghAskpass {
		t.Fatalf("expected cached askpass for same credential")
	}

	pool.close()
	for _, p := range []string{ghAskpass, glAskpass} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected temp askpass %q to be cleaned up, stat err=%v", p, err)
		}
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
}
