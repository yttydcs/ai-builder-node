//go:build !unix

package platform

import (
	"os"
	"strings"
	"testing"
)

func TestWorkspaceBootstrapSSHWindowsTempKeyCleanedUp(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMP", root)
	t.Setenv("TEMP", root)
	t.Setenv("TMPDIR", root)
	pool := newGitAuthPool(gitCredentialSet{Default: gitCredential{Type: "ssh_key", Secret: "synthetic-test-key-material"}})
	env, err := pool.envFor("ssh://git@git.example.test/repo.git")
	if err != nil {
		t.Fatalf("expected Windows SSH bootstrap env, got %v", err)
	}
	found := false
	for _, entry := range env {
		if strings.HasPrefix(entry, "GIT_SSH_COMMAND=") && strings.Contains(entry, "IdentitiesOnly=yes") {
			found = true
		}
		if strings.Contains(entry, "synthetic-test-key-material") {
			t.Fatal("SSH private key must not appear in process environment")
		}
	}
	if !found {
		t.Fatalf("expected GIT_SSH_COMMAND in env, got %v", env)
	}
	pool.close()
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected temporary SSH key file to be removed on close, remaining=%d err=%v", len(entries), err)
	}
}
