//go:build !unix

package platform

import (
	"os"
	"strings"
	"testing"
)

func TestWorkspaceBootstrapSSHWithoutPrivateSocketFailsClosed(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMP", root)
	t.Setenv("TEMP", root)
	t.Setenv("TMPDIR", root)
	pool := newGitAuthPool(gitCredentialSet{Default: gitCredential{Type: "ssh_key", Secret: "synthetic-test-key-material"}})
	defer pool.close()
	env, err := pool.envFor("ssh://git@git.example.test/repo.git")
	if err == nil || !strings.Contains(err.Error(), "private Unix agent socket") || env != nil {
		t.Fatalf("SSH bootstrap did not fail closed: %v", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatal("SSH fallback created a temporary key or socket file")
	}
}
