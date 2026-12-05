package platform

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func archiveFixture(t *testing.T, entries []tar.Header, bodies []string) []byte {
	t.Helper()
	var out bytes.Buffer
	gz := gzip.NewWriter(&out)
	tw := tar.NewWriter(gz)
	meta, _ := json.Marshal(nativeArchiveMeta{Version: 1, Vendor: "codex", NativeID: "native-test"})
	if err := tw.WriteHeader(&tar.Header{Name: "session/meta.json", Mode: 0600, Size: int64(len(meta))}); err != nil {
		t.Fatal(err)
	}
	_, _ = tw.Write(meta)
	for i, h := range entries {
		if h.Size == 0 && h.Typeflag != tar.TypeSymlink {
			h.Size = int64(len(bodies[i]))
		}
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag != tar.TypeSymlink {
			_, _ = tw.Write([]byte(bodies[i]))
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}
func TestSessionArchiveRejectsUnsafeEntries(t *testing.T) {
	for _, name := range []string{"../escape", "/absolute", "workspace/files/../../escape", `workspace/files/C:\escape`, "workspace/files/a/../b"} {
		t.Run(name, func(t *testing.T) {
			raw := archiveFixture(t, []tar.Header{{Name: name, Mode: 0600}}, []string{"bad"})
			if _, _, err := decodeSessionArchive(raw); err == nil {
				t.Fatal("unsafe archive accepted")
			}
		})
	}
	raw := archiveFixture(t, []tar.Header{{Name: "workspace/files/link", Typeflag: tar.TypeSymlink, Linkname: "../../outside"}}, []string{""})
	if _, _, err := decodeSessionArchive(raw); err == nil {
		t.Fatal("symlink accepted")
	}
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "workspace/files/bomb", Size: maxArchiveExtracted + 1})
	_ = gz.Close()
	if _, _, err := decodeSessionArchive(b.Bytes()); err == nil {
		t.Fatal("oversized extraction accepted")
	}
	raw = archiveFixture(t, []tar.Header{{Name: "workspace/files/file", Mode: 0600}}, []string{"ok"})
	raw[len(raw)-8] ^= 1
	if _, _, err := decodeSessionArchive(raw); err == nil {
		t.Fatal("corrupt gzip checksum accepted")
	}
}
func testArchiveGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	c := exec.Command("git", append([]string{"-C", dir}, args...)...)
	c.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+filepath.Join(t.TempDir(), "absent"))
	b, err := c.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v %s", args, err, b)
	}
	return strings.TrimSpace(string(b))
}
func TestSessionArchiveGitAndNativeRoundTrip(t *testing.T) {
	ctx := context.Background()
	source := t.TempDir()
	native := t.TempDir()
	t.Setenv("CODEX_HOME", native)
	testArchiveGit(t, source, "init")
	testArchiveGit(t, source, "config", "core.autocrlf", "false")
	if err := os.WriteFile(filepath.Join(source, "tracked.txt"), []byte("before\n"), 0600); err != nil {
		t.Fatal(err)
	}
	testArchiveGit(t, source, "add", ".")
	testArchiveGit(t, source, "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", "commit", "-m", "fixture")
	if err := os.WriteFile(filepath.Join(source, "tracked.txt"), []byte("after\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "untracked.txt"), []byte("uncommitted"), 0600); err != nil {
		t.Fatal(err)
	}
	rel := filepath.Join("sessions", "2026", "12", "rollout-native-test.jsonl")
	if err := os.MkdirAll(filepath.Dir(filepath.Join(native, rel)), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(native, rel), []byte("synthetic native transcript"), 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := packSessionArchive(ctx, source, "codex", "native-test")
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "clone")
	testArchiveGit(t, t.TempDir(), "-c", "core.autocrlf=false", "clone", "--no-local", source, dest)
	testArchiveGit(t, dest, "config", "core.autocrlf", "false")
	freshNative := t.TempDir()
	t.Setenv("CODEX_HOME", freshNative)
	if _, err := restoreSessionArchive(ctx, raw, dest, "codex", "native-test"); err != nil {
		t.Fatal(err)
	}
	for file, want := range map[string]string{"tracked.txt": "after\n", "untracked.txt": "uncommitted"} {
		got, err := os.ReadFile(filepath.Join(dest, file))
		if err != nil || string(got) != want {
			t.Fatalf("%s not restored: %q %v", file, got, err)
		}
	}
	got, err := os.ReadFile(filepath.Join(freshNative, rel))
	if err != nil || string(got) != "synthetic native transcript" {
		t.Fatalf("native restore: %q %v", got, err)
	}
	if _, err := restoreSessionArchive(ctx, raw, dest, "codex", "native-test"); err != nil {
		t.Fatal("repeat/PVC restore was not idempotent", err)
	}
	if _, err := restoreSessionArchive(ctx, raw, t.TempDir(), "codex", "different-thread"); err == nil {
		t.Fatal("wrong native identity accepted")
	}
	emptyDest := t.TempDir()
	if _, err := restoreSessionArchive(ctx, raw, emptyDest, "codex", "native-test"); err != nil {
		t.Fatalf("empty workspace bundle restore failed: %v", err)
	}
	if logOut := testArchiveGit(t, emptyDest, "log", "--oneline", "-n", "1"); !strings.Contains(logOut, "fixture") {
		t.Fatalf("expected restored commit history in empty workspace, got %q", logOut)
	}
	for file, want := range map[string]string{"tracked.txt": "after\n", "untracked.txt": "uncommitted"} {
		got, err := os.ReadFile(filepath.Join(emptyDest, file))
		if err != nil || string(got) != want {
			t.Fatalf("empty workspace %s not restored: %q %v", file, got, err)
		}
	}
}
func TestSessionArchivePlainWorkspaceAndDestinationLink(t *testing.T) {
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "file"), []byte("workspace edit"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODEX_HOME", t.TempDir())
	raw, err := packSessionArchive(context.Background(), cwd, "codex", "")
	if err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	if _, err := restoreSessionArchive(context.Background(), raw, dest, "codex", ""); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(filepath.Join(dest, "file"))
	if string(got) != "workspace edit" {
		t.Fatal(string(got))
	}
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "linked")); err != nil {
		t.Skip("symlink creation unavailable")
	}
	if err := writeArchiveFile(root, "linked/escape", archiveFile{data: []byte("bad")}); err == nil {
		t.Fatal("destination symlink accepted")
	}
	if _, err := os.Stat(filepath.Join(outside, "escape")); !os.IsNotExist(err) {
		t.Fatal("wrote outside archive root")
	}
}

func TestArchiveACPSubprocess(t *testing.T) {
	if os.Args[len(os.Args)-1] != "archive-acp-peer" {
		return
	}
	scan := bufio.NewScanner(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	for scan.Scan() {
		var request map[string]any
		if json.Unmarshal(scan.Bytes(), &request) != nil {
			os.Exit(2)
		}
		var result any
		switch stringValue(request, "method") {
		case "initialize":
			result = map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"loadSession": true}}
		case "session/load":
			_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "error": map[string]any{"code": -32000, "message": "native session does not exist on this worker"}})
			continue
		case "session/new":
			result = map[string]any{"sessionId": "fresh-native-thread"}
		case "session/prompt":
			result = map[string]any{"stopReason": "end_turn"}
		default:
			continue
		}
		_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": result})
	}
	os.Exit(0)
}
func TestRuntimeRestoresBeforeOpenFallsBackAndArchivesBeforeReclaim(t *testing.T) {
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	source := t.TempDir()
	if err := os.WriteFile(filepath.Join(source, "edit.txt"), []byte("saved workspace"), 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := packSessionArchive(context.Background(), source, "claude", "old-native-thread")
	if err != nil {
		t.Fatal(err)
	}
	var uploads atomic.Int32
	var reject atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-token" || r.URL.Path != "/api/v1/machines/machine-test/sessions/session-test/archive" {
			w.WriteHeader(403)
			return
		}
		if r.Method == "GET" {
			_, _ = w.Write(raw)
			return
		}
		if reject.Load() {
			w.WriteHeader(503)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		files, meta, err := decodeSessionArchive(body)
		if err != nil || meta.NativeID != "fresh-native-thread" || string(files["workspace/files/edit.txt"].data) != "saved workspace" {
			t.Errorf("invalid runtime archive: %v %+v", err, meta)
		}
		uploads.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	profile := HarnessConfig{ID: "claude", Name: "Archive fake provider", Protocol: "acp", Command: exe, Args: []string{"-test.run=^TestArchiveACPSubprocess$", "--", "archive-acp-peer"}}
	cwd := t.TempDir()
	r, err := NewRuntime(Config{ControllerURL: server.URL, Name: "archive-worker", Roots: []string{cwd}, Capacity: 1, DisableAutoDiscovery: true, Harnesses: []HarnessConfig{profile}}, filepath.Join(t.TempDir(), "node.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.ctx = context.Background()
	defer r.store.Close()
	defer r.shutdown()
	if err := r.store.Enroll("machine-test", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	if err := r.execute(Command{SessionID: "session-test", Type: "open", Payload: map[string]any{"harnessId": "claude", "cwd": cwd, "resumeSessionId": "old-native-thread", "persistArchive": true, "restoreArchive": true}}); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	session := r.sessions["session-test"]
	native := session.nativeSessionID
	r.mu.Unlock()
	if native != "fresh-native-thread" {
		t.Fatal("non-portable native session did not fall back")
	}
	if err := r.execute(Command{SessionID: "session-test", Type: "message", Payload: map[string]any{"text": "continue"}}); err != nil {
		t.Fatal(err)
	}
	if uploads.Load() != 1 {
		t.Fatal("completed turn was not archived")
	}
	reject.Store(true)
	if err := r.execute(Command{SessionID: "session-test", Type: "reclaim", Payload: map[string]any{}}); err == nil {
		t.Fatal("reclaim silently discarded an unarchived live session")
	}
	if _, err := r.session("session-test"); err != nil {
		t.Fatal("failed archival lost the live session", err)
	}
	reject.Store(false)
	if err := r.execute(Command{SessionID: "session-test", Type: "reclaim", Payload: map[string]any{}}); err != nil {
		t.Fatal(err)
	}
	if uploads.Load() != 2 {
		t.Fatal("reclaim did not retry archival")
	}
}

func TestSessionArchiveRecreatesManagedWorktreeOnNewWorker(t *testing.T) {
	m3Home(t)
	root := t.TempDir()
	remote := filepath.Join(root, "origin")
	m3Repo(t, remote)
	r := m3Runtime(t, root)
	source := filepath.Join(root, "managed")
	target := filepath.Join(source, "worktrees", "session_restore")
	if err := r.prepareArchiveWorktree(Command{SessionID: "session_restore", Payload: map[string]any{"cwd": target, "archiveWorktreeSource": source, "locationMode": "managed", "repoManifest": repoManifest{PrimaryRemoteURL: remote, DefaultBranch: "main"}}}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(target, "file.txt"))
	if err != nil || string(got) != "original\n" {
		t.Fatal("managed archived worktree not recreated", string(got), err)
	}
}
