//go:build unix

package platform

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
)

func TestWorkspaceBootstrapSSHMemoryAgent(t *testing.T) {
	// Unix socket paths have a small platform length limit.
	dir, err := os.MkdirTemp("", "aib-ssh-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(dir) })
	t.Setenv("TMPDIR", dir)
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	block, err := ssh.MarshalPrivateKey(key, "fixture@example.test")
	if err != nil {
		t.Fatal(err)
	}
	secret := string(pem.EncodeToMemory(block))
	pool := newGitAuthPool(gitCredentialSet{Default: gitCredential{Type: "ssh_key", Secret: secret}})
	t.Cleanup(pool.close)
	env, err := pool.envFor("ssh://git@git.example.test/repo.git")
	if err != nil {
		t.Fatal(err)
	}
	var socket string
	for _, entry := range env {
		if strings.Contains(entry, "PRIVATE KEY") || strings.HasPrefix(entry, "AIB_GIT_SECRET=") {
			t.Fatal("private key in Git child environment")
		}
		if path, ok := strings.CutPrefix(entry, "SSH_AUTH_SOCK="); ok {
			socket = path
		}
	}
	info, err := os.Lstat(socket)
	if err != nil || info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0600 {
		t.Fatalf("bootstrap agent socket is not private: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(socket))
	if err != nil || len(entries) != 1 || entries[0].Name() != "agent" {
		t.Fatal("bootstrap agent directory contains something other than the socket")
	}
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := agent.NewClient(conn)
	keys, err := client.List()
	if err != nil || len(keys) != 1 {
		t.Fatal("agent did not offer the fixture key")
	}
	data := []byte("fixture")
	signature, err := client.Sign(keys[0], data)
	if err != nil || keys[0].Verify(data, signature) != nil {
		t.Fatal("in-memory SSH agent could not sign")
	}
	if err := client.RemoveAll(); err == nil {
		t.Fatal("SSH bootstrap agent accepted a mutation")
	}
	pool.close()
	if _, err := os.Lstat(filepath.Dir(socket)); !os.IsNotExist(err) {
		t.Fatal("the bootstrap agent socket directory was retained")
	}
	if _, err := client.List(); err == nil {
		t.Fatal("SSH agent connection survived bootstrap")
	}
}
