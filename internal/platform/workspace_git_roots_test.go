package platform

import (
	"bytes"
	"context"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestM3LocalGitRemotesRespectRootsBeforeCloneAndFetch(t *testing.T) {
	m3Home(t)
	root, _ := canonicalDirectory(t.TempDir())
	outside, _ := canonicalDirectory(t.TempDir())
	inside := filepath.Join(root, "origin")
	m3Repo(t, inside)
	m3Repo(t, outside)
	r := m3Runtime(t, root)
	fileURL := func(p string) string {
		p = filepath.ToSlash(p)
		if len(p) > 1 && p[1] == ':' {
			p = "/" + p
		}
		return (&url.URL{Scheme: "file", Path: p}).String()
	}
	for _, remote := range []string{outside, fileURL(outside)} {
		cwd := filepath.Join(root, "denied-clone")
		if err := r.syncRepository(context.Background(), cwd, remote, "main", nil); err == nil {
			t.Fatal("cloned outside roots", remote)
		}
		if _, err := os.Stat(cwd); !os.IsNotExist(err) {
			t.Fatal("denied clone created directory", err)
		}
	}
	base := filepath.Join(root, "base")
	if err := r.syncRepository(context.Background(), base, fileURL(inside), "main", nil); err != nil {
		t.Fatal(err)
	}
	for _, remote := range []string{outside, fileURL(outside)} {
		if err := r.syncRepository(context.Background(), base, remote, "main", nil); err == nil {
			t.Fatal("fetched outside roots")
		}
		if got := strings.TrimSpace(m1Git(t, base, "remote", "get-url", "origin")); got != inside && got != filepath.ToSlash(inside) {
			t.Fatal("denied fetch changed origin", got)
		}
	}
	link := filepath.Join(root, "escape")
	if err := os.Symlink(outside, link); err == nil {
		if err := r.syncRepository(context.Background(), filepath.Join(root, "denied-symlink"), link, "main", nil); err == nil {
			t.Fatal("symlink source escaped roots")
		}
	}
	manifest := repoManifest{PrimaryRemoteURL: inside, DefaultBranch: "main", Subrepos: []repoEntry{{RelPath: "repo/outside", RemoteURL: fileURL(outside)}}}
	if _, err := r.syncManaged(Command{Payload: map[string]any{"cwd": filepath.Join(root, "managed"), "repoManifest": manifest}}); err == nil {
		t.Fatal("manifest subrepo escaped roots")
	}
	if _, _, err := r.createWorktree(Command{SessionID: "session_root_escape", Payload: map[string]any{"cwd": filepath.Join(root, "managed-worktree"), "locationMode": "managed", "repoManifest": repoManifest{PrimaryRemoteURL: outside}}}); err == nil {
		t.Fatal("managed worktree escaped roots")
	}
	linkedEscape := filepath.Join(root, "linked-escape")
	m1Git(t, outside, "worktree", "add", linkedEscape, "-b", "escape-branch")
	if err := r.syncRepository(context.Background(), filepath.Join(root, "denied-linked"), linkedEscape, "escape-branch", nil); err == nil {
		t.Fatal("linked worktree with external commondir escaped roots")
	}
	altRepo := filepath.Join(root, "alt-escape")
	m3Repo(t, altRepo)
	if err := os.WriteFile(filepath.Join(altRepo, ".git", "objects", "info", "alternates"), []byte(filepath.Join(outside, ".git", "objects")+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.syncRepository(context.Background(), filepath.Join(root, "denied-alt"), altRepo, "main", nil); err == nil {
		t.Fatal("alternates pointing outside roots escaped roots")
	}
	var pb probeBuffer
	if _, err := io.Copy(&pb, bytes.NewReader(make([]byte, (512<<10)+1))); err == nil {
		t.Fatal("probeBuffer ReadFrom bypassed 512 KiB cap")
	}
}
