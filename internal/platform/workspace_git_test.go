package platform

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func m3Home(t *testing.T) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
}
func m3Repo(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	m1Git(t, dir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "file.txt"), []byte("original\n"), 0600); err != nil {
		t.Fatal(err)
	}
	m1Git(t, dir, "add", "file.txt")
	m1Git(t, dir, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-m", "initial")
}
func m3Runtime(t *testing.T, root string) *Runtime {
	t.Helper()
	profile := corePeer(t, "acp-peer")
	r, err := NewRuntime(Config{ControllerURL: "https://controller.test", Name: "Git fixture", Roots: []string{root}, Capacity: 4, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.ctx = context.Background()
	if err := r.store.Enroll("machine_m3", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		r.shutdown()
		if err := r.store.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}
func m3Write(t *testing.T, p, content string) {
	t.Helper()
	if err := os.WriteFile(p, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestM3ManagedCloneFetchWorktreeSubreposDiffCleanup(t *testing.T) {
	m3Home(t)
	root, _ := canonicalDirectory(t.TempDir())
	remote := filepath.Join(root, "origin")
	sub := filepath.Join(root, "sub-origin")
	m3Repo(t, remote)
	m3Repo(t, sub)
	bare := filepath.Join(root, "remote.git")
	m1Git(t, root, "clone", "--bare", remote, bare)
	r := m3Runtime(t, root)
	managed := filepath.Join(root, "managed")
	manifest := repoManifest{PrimaryRemoteURL: bare, DefaultBranch: "main", Subrepos: []repoEntry{{RelPath: "repo/backend", RemoteURL: sub, DefaultBranch: "main"}}}
	c := Command{SessionID: "session_managed", Payload: map[string]any{"cwd": managed, "locationMode": "managed", "repoManifest": manifest}}
	base, err := r.syncManaged(c)
	if err != nil {
		t.Fatal(err)
	}
	if got := m1Git(t, base, "status", "--porcelain"); got != "" {
		t.Fatal("base not clean", got)
	}
	m3Write(t, filepath.Join(remote, "file.txt"), "fetched\n")
	m1Git(t, remote, "add", ".")
	m1Git(t, remote, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-m", "advance")
	m1Git(t, remote, "push", bare, "main")
	if _, err := r.syncManaged(c); err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(filepath.Join(base, "file.txt")); err != nil || string(raw) != "fetched\n" {
		t.Fatal(string(raw), err)
	}
	cwd, branch, err := r.createWorktree(c)
	if err != nil {
		t.Fatal(err)
	}
	if cwd != filepath.Join(managed, "worktrees", c.SessionID) || branch != "aib/"+c.SessionID {
		t.Fatal(cwd, branch)
	}
	m3Write(t, filepath.Join(cwd, "file.txt"), "isolated\n")
	m3Write(t, filepath.Join(cwd, "repo", "backend", "new.txt"), "untracked\n")
	diff, err := r.gitDiff(Command{Payload: map[string]any{"cwd": cwd}})
	if err != nil {
		t.Fatal(err)
	}
	if !diff.IsGitRepo || !diff.Worktree || diff.Branch != branch || !strings.Contains(diff.Diff, "+isolated") {
		t.Fatalf("%+v", diff)
	}
	found := false
	for _, f := range diff.Files {
		if f.Path == "repo/backend/new.txt" && f.Status == "??" {
			found = true
		}
	}
	if !found {
		t.Fatal(diff.Files)
	}
	cleanup := Command{SessionID: c.SessionID, Payload: map[string]any{"cwd": cwd, "branch": branch}}
	if err := r.cleanupGitWorktree(cleanup); err == nil || !strings.Contains(err.Error(), "uncommitted") {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cwd, "file.txt")); err != nil {
		t.Fatal("safe cleanup removed data", err)
	}
	cleanup.Payload["force"] = true
	if err := r.cleanupGitWorktree(cleanup); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(cwd); !os.IsNotExist(err) {
		t.Fatal("worktree retained", err)
	}
	if got := m1Git(t, base, "branch", "--list", branch); got != "" {
		t.Fatal(got)
	}
	if got := m1Git(t, filepath.Join(base, "repo", "backend"), "branch", "--list", branch); got != "" {
		t.Fatal(got)
	}
}

func TestM3AttachedRootAndSiblingPatchOpenHibernateResume(t *testing.T) {
	for _, rootLevel := range []bool{false, true} {
		t.Run(map[bool]string{false: "sibling", true: "root"}[rootLevel], func(t *testing.T) {
			m3Home(t)
			root, _ := canonicalDirectory(t.TempDir())
			source := root
			if !rootLevel {
				source = filepath.Join(root, "source")
			}
			m3Repo(t, source)
			m3Write(t, filepath.Join(source, "file.txt"), "transferred\n")
			patch := m1Git(t, source, "diff", "HEAD")
			m1Git(t, source, "restore", "file.txt")
			r := m3Runtime(t, root)
			c := Command{SessionID: "session_attached", Payload: map[string]any{"harnessId": "peer", "cwd": source, "worktree": true, "locationMode": "attached", "uncommittedPatch": patch}}
			if err := r.open(c); err != nil {
				t.Fatal(err)
			}
			s := r.sessions[c.SessionID]
			cwd := s.cwd
			want := filepath.Join(root, ".aib-worktrees", "source-"+c.SessionID)
			if rootLevel {
				want = filepath.Join(root, ".aib-worktrees", c.SessionID)
			}
			if cwd != want {
				t.Fatal(cwd, want)
			}
			if got := m1Git(t, source, "status", "--porcelain"); got != "" {
				t.Fatal("parent contaminated", got)
			}
			if got, err := os.ReadFile(filepath.Join(cwd, "file.txt")); err != nil || string(got) != "transferred\n" {
				t.Fatal(string(got), err)
			}
			found := false

			r.store.mu.Lock()
			for _, item := range r.store.data.Outbox {
				raw, _ := json.Marshal(item.Body)
				if bytes.Contains(raw, []byte("worktree_ready")) {
					found = true
				}
			}
			r.store.mu.Unlock()
			if !found {
				t.Fatal("missing worktree_ready event")
			}
			native := s.nativeSessionID
			if err := r.execute(Command{Type: "reclaim", SessionID: c.SessionID, Payload: map[string]any{}}); err != nil {
				t.Fatal(err)
			}
			c.Payload = map[string]any{"harnessId": "peer", "cwd": cwd, "resumeSessionId": native}
			if err := r.open(c); err != nil {
				t.Fatal(err)
			}
			if r.sessions[c.SessionID].cwd != cwd {
				t.Fatal("resume moved worktree")
			}
			if err := r.execute(Command{Type: "reclaim", SessionID: c.SessionID, Payload: map[string]any{}}); err != nil {
				t.Fatal(err)
			}
			m1Git(t, cwd, "restore", "file.txt")
			if err := r.cleanupGitWorktree(Command{SessionID: c.SessionID, Payload: map[string]any{"cwd": cwd, "branch": "aib/" + c.SessionID}}); err != nil {
				t.Fatal(err)
			}
			if got := m1Git(t, source, "status", "--porcelain"); got != "" {
				t.Fatal(got)
			}
		})
	}
}

func TestM3GitDiffBoundAndNonRepoAndPaths(t *testing.T) {
	m3Home(t)
	root, _ := canonicalDirectory(t.TempDir())
	repo := filepath.Join(root, "source")
	m3Repo(t, repo)
	r := m3Runtime(t, root)
	m3Write(t, filepath.Join(repo, "file.txt"), strings.Repeat("large line\n", 40000))
	diff, err := r.gitDiff(Command{Payload: map[string]any{"cwd": repo}})
	if err != nil {
		t.Fatal(err)
	}
	if !diff.Truncated || len(diff.Diff) > 256<<10 || diff.Files[0].Additions != 40000 {
		t.Fatalf("%d %+v %v", len(diff.Diff), diff.Files, err)
	}
	untrackedRepo := filepath.Join(root, "untracked-repo")
	m3Repo(t, untrackedRepo)
	if err := os.MkdirAll(filepath.Join(untrackedRepo, "static"), 0700); err != nil {
		t.Fatal(err)
	}
	m3Write(t, filepath.Join(untrackedRepo, "static", "app.js"), "const ready = true;\nconsole.log(ready);\n")
	if err := os.WriteFile(filepath.Join(untrackedRepo, "static", "icon.bin"), []byte{0x89, 0x50, 0x00, 0x01}, 0600); err != nil {
		t.Fatal(err)
	}
	diff, err = r.gitDiff(Command{Payload: map[string]any{"cwd": untrackedRepo}})
	if err != nil {
		t.Fatal(err)
	}
	if len(diff.Files) != 2 || !strings.Contains(diff.Diff, "diff --git a/static/app.js b/static/app.js") || !strings.Contains(diff.Diff, "+const ready = true;") || !strings.Contains(diff.Diff, "Binary files /dev/null and b/static/icon.bin differ") {
		t.Fatalf("unexpected untracked diff: files=%+v diff=%s", diff.Files, diff.Diff)
	}
	foundJS := false
	for _, f := range diff.Files {
		if f.Path == "static/app.js" && f.Status == "??" && f.Additions == 2 {
			foundJS = true
		}
	}
	if !foundJS {
		t.Fatalf("expected static/app.js with Additions=2, got %+v", diff.Files)
	}
	empty := filepath.Join(root, "empty")
	if err := os.Mkdir(empty, 0700); err != nil {
		t.Fatal(err)
	}
	diff, err = r.gitDiff(Command{Payload: map[string]any{"cwd": empty}})
	if err != nil || diff.IsGitRepo || len(diff.Files) != 0 {
		t.Fatal(diff, err)
	}
	if _, err := r.gitDiff(Command{Payload: map[string]any{"cwd": t.TempDir()}}); err == nil {
		t.Fatal("outside diff admitted")
	}
	if _, _, err := r.createWorktree(Command{SessionID: "../escape", Payload: map[string]any{"cwd": repo}}); err == nil {
		t.Fatal("invalid session admitted")
	}
}

func TestM3CLIWorktreeSyncUncommittedAndCredentialAskpass(t *testing.T) {
	m3Home(t)
	root, _ := canonicalDirectory(t.TempDir())
	m3Repo(t, root)
	t.Chdir(root)
	m3Write(t, filepath.Join(root, "file.txt"), "CLI patch\n")
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	t.Setenv("AIB_SESSION_TOKEN", "asess_"+strings.Repeat("b", 32))
	var out bytes.Buffer
	if err := RunAIB(context.Background(), []string{"session", "start", "--harness", "peer", "--prompt", "test", "--sync-uncommitted"}, strings.NewReader(""), &out); err != nil {
		t.Fatal(err)
	}
	if body["worktree"] != true || !strings.Contains(body["uncommittedPatch"].(string), "+CLI patch") {
		t.Fatal(body)
	}
	seen := false
	auth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if ok && user == "fixture" && password == "private-secret" {
			seen = true
			w.WriteHeader(404)
			return
		}
		w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
		w.WriteHeader(401)
	}))
	defer auth.Close()
	env, cleanup, err := gitAuth(gitCredential{Type: "password", Username: "fixture", Secret: "private-secret"})
	if err != nil {
		t.Fatal(err)
	}
	var script string
	for _, e := range env {
		if p, ok := strings.CutPrefix(e, "GIT_ASKPASS="); ok {
			script = p
		}
	}
	_, err = runGit(context.Background(), root, env, nil, "ls-remote", auth.URL+"/repo.git")
	if err == nil || strings.Contains(err.Error(), "private-secret") || !seen {
		t.Fatal("askpass was not used safely", err, seen)
	}
	raw, _ := os.ReadFile(script)
	if bytes.Contains(raw, []byte("private-secret")) {
		t.Fatal("secret in askpass script")
	}
	cleanup()
	if _, err := os.Stat(script); !os.IsNotExist(err) {
		t.Fatal("askpass retained", err)
	}
	if os.Getenv("AIB_GIT_SECRET") != "" {
		t.Fatal("Git credential leaked into parent environment")
	}
}

func TestM3ManagedOpenAndCompoundWorkspaceCleanup(t *testing.T) {
	for _, primary := range []bool{true, false} {
		t.Run(map[bool]string{true: "primary", false: "compound"}[primary], func(t *testing.T) {
			m3Home(t)
			root, _ := canonicalDirectory(t.TempDir())
			remote := filepath.Join(root, "remote")
			m3Repo(t, remote)
			r := m3Runtime(t, root)
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			r.cfg.Harnesses[0] = HarnessConfig{ID: "peer", Name: "Git environment fixture", Protocol: "acp", Command: executable, Args: []string{"-test.run=^TestM3GitHarnessPeer$", "--", "git-environment-peer"}}
			managed := filepath.Join(root, "managed")
			manifest := repoManifest{Subrepos: []repoEntry{{RelPath: "repo/backend", RemoteURL: remote}}}
			if primary {
				manifest.PrimaryRemoteURL = remote
			}
			c := Command{SessionID: "session_auto", Payload: map[string]any{"harnessId": "peer", "cwd": managed, "worktree": true, "locationMode": "managed", "repoManifest": manifest, "gitCredential": gitCredential{Type: "password", Secret: "git-only-secret"}}}
			if err := r.open(c); err != nil {
				t.Fatal(err)
			}
			cwd := r.sessions[c.SessionID].cwd
			if cwd != filepath.Join(managed, "worktrees", c.SessionID) {
				t.Fatal(cwd)
			}
			if _, err := os.Stat(filepath.Join(cwd, "repo", "backend", "file.txt")); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(r.store.path)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(raw, []byte("git-only-secret")) {
				t.Fatal("Git secret persisted by open")
			}
			if err := r.execute(Command{Type: "reclaim", SessionID: c.SessionID, Payload: map[string]any{}}); err != nil {
				t.Fatal(err)
			}
			cleanup := Command{SessionID: c.SessionID, Payload: map[string]any{"cwd": cwd, "branch": "aib/" + c.SessionID}}
			if !primary {
				m3Write(t, filepath.Join(cwd, "root-note.txt"), "preserve me")
				if err := r.cleanupGitWorktree(cleanup); err == nil {
					t.Fatal("compound root uncommitted file lost")
				}
				if err := os.Remove(filepath.Join(cwd, "root-note.txt")); err != nil {
					t.Fatal(err)
				}
			}
			if primary {
				m1Git(t, cwd, "checkout", "-b", "feature/user-branch")
			}
			if err := r.cleanupGitWorktree(cleanup); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(cwd); !os.IsNotExist(err) {
				t.Fatal("workspace directory retained", err)
			}
		})
	}
}

func TestM3InvalidPatchRollsBackAndDiffDispatchPersistsNoSecrets(t *testing.T) {
	m3Home(t)
	root, _ := canonicalDirectory(t.TempDir())
	source := filepath.Join(root, "source")
	m3Repo(t, source)
	r := m3Runtime(t, root)
	if _, _, err := r.createWorktree(Command{SessionID: "session_badpatch", Payload: map[string]any{"cwd": source, "uncommittedPatch": "invalid patch"}}); err == nil {
		t.Fatal("invalid patch accepted")
	}
	if got := m1Git(t, source, "branch", "--list", "aib/session_badpatch"); got != "" {
		t.Fatal("failed worktree branch retained", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx = ctx
	defer func() { cancel(); r.wg.Wait() }()
	managed := filepath.Join(root, "managed")
	credential := gitCredential{Type: "password", Secret: "queued-git-secret"}
	sync := Command{ID: "command_sync", MachineID: "machine_m3", Type: "repo_sync", Payload: map[string]any{"cwd": managed, "repoManifest": repoManifest{PrimaryRemoteURL: source}, "gitCredential": credential}}
	if err := r.dispatch(sync); err != nil {
		t.Fatal(err)
	}
	await := func(id string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			r.store.mu.Lock()
			record := r.store.data.Commands[id]
			r.store.mu.Unlock()
			if record.Complete {
				if record.Result["ok"] != true {
					t.Fatal(record.Result)
				}
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("Git command did not complete")
	}
	await(sync.ID)
	diff := Command{ID: "command_diff", MachineID: "machine_m3", Type: "git_diff", Payload: map[string]any{"cwd": filepath.Join(managed, "base")}}
	if err := r.dispatch(diff); err != nil {
		t.Fatal(err)
	}
	await(diff.ID)
	raw, err := os.ReadFile(r.store.path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("queued-git-secret")) {
		t.Fatal("queued Git secret persisted")
	}
}

func TestM3GitHarnessPeer(t *testing.T) {
	if os.Args[len(os.Args)-1] != "git-environment-peer" {
		return
	}
	// The Go test runner may supply ordinary SSH flags. Temporary credential
	// paths and material created by repo_sync must never reach the Harness.
	for _, entry := range os.Environ() {
		if strings.Contains(entry, "git-only-secret") || strings.Contains(entry, "aib-git-auth-") || strings.HasPrefix(entry, "AIB_GIT_SECRET=") || strings.HasPrefix(entry, "AIB_GIT_USERNAME=") {
			os.Exit(9)
		}
	}
	cwd, err := os.Getwd()
	if err != nil || !strings.Contains(filepath.ToSlash(cwd), "/worktrees/session_auto") {
		os.Exit(10)
	}
	scanner := bufio.NewScanner(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	for scanner.Scan() {
		var request map[string]any
		if json.Unmarshal(scanner.Bytes(), &request) != nil {
			os.Exit(11)
		}
		var result any
		switch request["method"] {
		case "initialize":
			result = map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"loadSession": true}}
		case "session/new":
			result = map[string]any{"sessionId": "native-git-fixture"}
		case "session/load":
			result = map[string]any{}
		default:
			os.Exit(12)
		}
		if encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": result}) != nil {
			os.Exit(13)
		}
	}
	os.Exit(0)
}

func TestUnattendedWorktreeFallbackChecksParentGit(t *testing.T) {
	root := t.TempDir()
	plain := filepath.Join(root, "plain")
	repo := filepath.Join(root, "tracked")
	subdir := filepath.Join(repo, "nested")
	for _, dir := range []string{plain, subdir, filepath.Join(repo, ".git")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := checkOutsideGitWorktree(plain); err != nil {
		t.Fatal(err)
	}
	if err := checkOutsideGitWorktree(subdir); err == nil {
		t.Fatal("unattended fallback would open a subdirectory of a Git checkout")
	}
}

func TestManagedParallelMultiSubrepoSyncProgressAndSingleBranch(t *testing.T) {
	root := t.TempDir()
	r := m3Runtime(t, root)

	subrepos := make([]repoEntry, 0, 8)
	sources := make([]string, 0, 8)
	for i := 0; i < 8; i++ {
		name := fmt.Sprintf("svc-%02d", i)
		src := filepath.Join(root, "src", name)
		m3Repo(t, src)
		m1Git(t, src, "branch", "extra-unused")
		m1Git(t, src, "tag", "v0.1.0")
		sources = append(sources, src)
		subrepos = append(subrepos, repoEntry{
			RelPath:       "repo/" + name,
			RemoteURL:     src,
			DefaultBranch: "main",
		})
	}

	base := filepath.Join(root, "managed-primary", "base")
	c := Command{
		SessionID: "session_parallel_sync",
		Payload: map[string]any{
			"cwd":          base,
			"locationMode": "managed",
			"repoManifest": repoManifest{Subrepos: subrepos},
		},
	}
	if _, err := r.ensureManagedPrimary(c); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 8; i++ {
		name := fmt.Sprintf("svc-%02d", i)
		dst := filepath.Join(base, "repo", name)
		if _, err := os.Stat(filepath.Join(dst, ".git")); err != nil {
			t.Fatalf("missing subrepo %s: %v", name, err)
		}
		if tags := strings.TrimSpace(m1Git(t, dst, "tag", "-l")); tags != "" {
			t.Fatalf("expected --no-tags clone for %s, got tags %q", name, tags)
		}
		if branches := m1Git(t, dst, "branch", "-r"); strings.Contains(branches, "extra-unused") {
			t.Fatalf("expected --single-branch clone for %s, got %q", name, branches)
		}
	}

	entries, err := os.ReadDir(filepath.Join(base, "repo"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".aib-clone-") {
			t.Fatalf("leftover staging directory: %s", entry.Name())
		}
	}

	progressNotices := 0
	r.store.mu.Lock()
	for _, item := range r.store.data.Outbox {
		if bytes.Contains(item.Body, []byte("workspace_repo_sync")) {
			progressNotices++
		}
	}
	r.store.mu.Unlock()
	if progressNotices < 2 {
		t.Fatalf("expected workspace_repo_sync progress notices, got %d", progressNotices)
	}

	// Advance one source repo and verify parallel syncManaged fetches it cleanly.
	m3Write(t, filepath.Join(sources[0], "file.txt"), "parallel-updated\n")
	m1Git(t, sources[0], "add", ".")
	m1Git(t, sources[0], "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-m", "advance")
	syncCmd := Command{
		SessionID: "session_parallel_sync",
		Payload: map[string]any{
			"cwd":          filepath.Join(root, "managed-primary"),
			"locationMode": "managed",
			"repoManifest": repoManifest{Subrepos: subrepos},
		},
	}
	if _, err := r.syncManaged(syncCmd); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(base, "repo", "svc-00", "file.txt"))
	if err != nil || string(raw) != "parallel-updated\n" {
		t.Fatalf("expected updated file after parallel syncManaged, got %q err=%v", string(raw), err)
	}
}

func TestManagedCloneFailureLeavesNoPartialDir(t *testing.T) {
	root := t.TempDir()
	src := filepath.Join(root, "src")
	m3Repo(t, src)
	r := m3Runtime(t, root)

	target := filepath.Join(root, "dest", "repo-a")
	err := r.cloneRepositoryIfMissing(context.Background(), target, src, "nonexistent-branch", nil)
	if err == nil {
		t.Fatal("expected clone error for nonexistent branch")
	}
	if _, statErr := os.Lstat(target); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed clone left target behind: %v", statErr)
	}
	entries, readErr := os.ReadDir(filepath.Dir(target))
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".aib-clone-") {
			t.Fatalf("failed clone left staging dir behind: %s", entry.Name())
		}
	}
}
