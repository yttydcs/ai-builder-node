package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func reviewArchiveCommit(t *testing.T, dir, message string) string {
	t.Helper()
	testArchiveGit(t, dir, "add", ".")
	testArchiveGit(t, dir, "-c", "user.name=Archive fixture", "-c", "user.email=archive@example.invalid", "commit", "-m", message)
	return testArchiveGit(t, dir, "rev-parse", "HEAD")
}
func TestArchiveBundlePreservesUnpushedCommitsOnFreshClone(t *testing.T) {
	m3Home(t)
	t.Setenv("CODEX_HOME", t.TempDir())
	origin := t.TempDir()
	testArchiveGit(t, origin, "init", "-b", "main")
	_ = os.WriteFile(filepath.Join(origin, "tracked.txt"), []byte("base\n"), 0600)
	base := reviewArchiveCommit(t, origin, "pushed base")
	source := filepath.Join(t.TempDir(), "source")
	testArchiveGit(t, t.TempDir(), "clone", origin, source)
	testArchiveGit(t, source, "checkout", "-b", "feature/unpushed")
	_ = os.WriteFile(filepath.Join(source, "tracked.txt"), []byte("local commit one\n"), 0600)
	first := reviewArchiveCommit(t, source, "local first")
	_ = os.WriteFile(filepath.Join(source, "second.txt"), []byte("local second"), 0600)
	head := reviewArchiveCommit(t, source, "local second")
	_ = os.WriteFile(filepath.Join(source, "tracked.txt"), []byte("dirty edit after local commits\n"), 0600)
	_ = os.WriteFile(filepath.Join(source, "untracked.txt"), []byte("new untracked data"), 0600)
	raw, err := packSessionArchive(context.Background(), source, "codex", "thread-bundle")
	if err != nil {
		t.Fatal(err)
	}
	files, _, err := decodeSessionArchive(raw)
	if err != nil {
		t.Fatal(err)
	}
	var meta workspaceArchiveMeta
	_ = json.Unmarshal(files["workspace/meta.json"].data, &meta)
	if len(files["workspace/repo.bundle"].data) == 0 || meta.HeadCommit != head || meta.Branch != "feature/unpushed" {
		t.Fatal("bundle/branch metadata missing")
	}
	dest := filepath.Join(t.TempDir(), "fresh")
	testArchiveGit(t, t.TempDir(), "clone", origin, dest)
	if _, err := archiveGit(context.Background(), dest, "cat-file", "-e", head+"^{commit}"); err == nil {
		t.Fatal("fixture origin unexpectedly contains local commit")
	}
	if _, err := restoreSessionArchive(context.Background(), raw, dest, "codex", "thread-bundle"); err != nil {
		t.Fatal(err)
	}
	for _, commit := range []string{base, first, head} {
		testArchiveGit(t, dest, "cat-file", "-e", commit+"^{commit}")
	}
	if got := testArchiveGit(t, dest, "rev-parse", "HEAD"); got != head {
		t.Fatal("local HEAD lost", got)
	}
	if got := testArchiveGit(t, dest, "symbolic-ref", "--short", "HEAD"); got != "feature/unpushed" {
		t.Fatal("branch lost", got)
	}
	for name, want := range map[string]string{"tracked.txt": "dirty edit after local commits\n", "second.txt": "local second", "untracked.txt": "new untracked data"} {
		got, err := os.ReadFile(filepath.Join(dest, name))
		if err != nil || string(got) != want {
			t.Fatal(name, string(got), err)
		}
	}
	if _, err := restoreSessionArchive(context.Background(), raw, dest, "codex", "thread-bundle"); err != nil {
		t.Fatal("repeated bundle restore failed", err)
	}
}
func TestArchiveBundleRestoresPersonalGitRepositoryWithoutManifest(t *testing.T) {
	m3Home(t)
	t.Setenv("CODEX_HOME", t.TempDir())
	source := t.TempDir()
	testArchiveGit(t, source, "init", "-b", "private-branch")
	_ = os.WriteFile(filepath.Join(source, "local.txt"), []byte("local repository"), 0600)
	head := reviewArchiveCommit(t, source, "never published")
	raw, err := packSessionArchive(context.Background(), source, "codex", "")
	if err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	if _, err := restoreSessionArchive(context.Background(), raw, dest, "codex", ""); err != nil {
		t.Fatal(err)
	}
	if testArchiveGit(t, dest, "rev-parse", "HEAD") != head || testArchiveGit(t, dest, "symbolic-ref", "--short", "HEAD") != "private-branch" {
		t.Fatal("personal Git history/branch not restored")
	}
	got, _ := os.ReadFile(filepath.Join(dest, "local.txt"))
	if string(got) != "local repository" {
		t.Fatal("personal committed file not restored")
	}
}
func TestArchiveBundlePreservesDetachedUnreferencedHEAD(t *testing.T) {
	m3Home(t)
	t.Setenv("CODEX_HOME", t.TempDir())
	source := t.TempDir()
	testArchiveGit(t, source, "init", "-b", "main")
	_ = os.WriteFile(filepath.Join(source, "a"), []byte("base"), 0600)
	base := reviewArchiveCommit(t, source, "base")
	testArchiveGit(t, source, "checkout", "--detach")
	_ = os.WriteFile(filepath.Join(source, "a"), []byte("detached commit"), 0600)
	head := reviewArchiveCommit(t, source, "detached only")
	if head == base {
		t.Fatal("fixture")
	}
	raw, err := packSessionArchive(context.Background(), source, "codex", "")
	if err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	if _, err := restoreSessionArchive(context.Background(), raw, dest, "codex", ""); err != nil {
		t.Fatal(err)
	}
	if testArchiveGit(t, dest, "rev-parse", "HEAD") != head {
		t.Fatal("detached commit lost")
	}
}
func TestArchiveBundleFallsBackToBoundedUpstreamIncrement(t *testing.T) {
	m3Home(t)
	origin := t.TempDir()
	testArchiveGit(t, origin, "init", "-b", "main")
	large := make([]byte, 64<<10)
	_, _ = rand.New(rand.NewSource(1)).Read(large)
	_ = os.WriteFile(filepath.Join(origin, "large.bin"), large, 0600)
	reviewArchiveCommit(t, origin, "large upstream history")
	source := filepath.Join(t.TempDir(), "source")
	testArchiveGit(t, t.TempDir(), "clone", origin, source)
	_ = os.WriteFile(filepath.Join(source, "local.txt"), []byte("unpushed increment"), 0600)
	head := reviewArchiveCommit(t, source, "small local commit")
	bundle, err := createArchiveGitBundle(context.Background(), source, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if len(bundle) > 4096 || !bytes.Contains(bundle[:min(len(bundle), 1024)], []byte("# v2 git bundle")) {
		t.Fatal("bounded incremental bundle missing")
	}
	dest := filepath.Join(t.TempDir(), "fresh")
	testArchiveGit(t, t.TempDir(), "clone", origin, dest)
	if err := restoreArchiveGitBundle(context.Background(), dest, bundle, head); err != nil {
		t.Fatal(err)
	}
	testArchiveGit(t, dest, "cat-file", "-e", head+"^{commit}")
	if err := restoreArchiveGitBundle(context.Background(), t.TempDir(), bundle, head); err == nil {
		t.Fatal("missing incremental prerequisite accepted")
	}
	if _, err := createArchiveGitBundle(context.Background(), origin, 4096); err == nil || !strings.Contains(err.Error(), "no upstream") {
		t.Fatal("oversized archive without upstream did not fail explicitly", err)
	}
	if err := restoreArchiveGitBundle(context.Background(), t.TempDir(), make([]byte, maxArchiveGitBundle+1), head); err == nil {
		t.Fatal("oversized bundle accepted")
	}
}
