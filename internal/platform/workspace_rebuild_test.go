package platform

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkspaceRebuildRestoresSourceBeforeColdOpen(t *testing.T) {
	r, _ := reclaimRuntime(t, 1)
	t.Setenv("CODEX_HOME", t.TempDir())
	source := t.TempDir()
	writeFirstClassWorkspaceFixture(t, filepath.Join(source, "notes.txt"), "archived")
	raw, err := packSessionArchive(t.Context(), source, "codex", "native-test")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != "GET" || req.URL.Path != "/api/v1/machines/machine-test/workspace-commands/command-rebuild/archive" ||
			req.Header.Get("Authorization") != "Bearer test-token" {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", "application/gzip")
		_, _ = w.Write(raw)
	}))
	defer server.Close()
	r.client = NewClient(server.URL, r.store)
	destination := filepath.Join(r.cfg.Roots[0], "main")
	_, err = r.workspaceOperation(t.Context(), Command{ID: "command-rebuild", Type: "workspace_prepare", Payload: map[string]any{
		"workspace": workspaceDisk{ID: wsFixtureParent, Kind: "main", Path: destination},
		"rebuild":   true, "createDirectory": true, "workspaceArchiveSessionId": "session-archived",
	}})
	if err != nil {
		t.Fatal(err)
	}
	requireWorkspaceFile(t, destination, "notes.txt", "archived")
	writeFirstClassWorkspaceFixture(t, filepath.Join(destination, "notes.txt"), "live edit")
	if _, err := restoreSessionArchiveMode(t.Context(), raw, destination, "codex", "native-test", "native_only"); err != nil {
		t.Fatal(err)
	}
	requireWorkspaceFile(t, destination, "notes.txt", "live edit")
}

func TestWorkspaceRebuildRestoresBranchBaselineOnAnotherRoot(t *testing.T) {
	m3Home(t)
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := filepath.Join(root, "seed")
	m3Repo(t, seed)
	baseCommit := testArchiveGit(t, seed, "rev-parse", "HEAD")
	roots := []string{root}
	for _, worker := range []string{"worker-old", "worker-new"} {
		dir := filepath.Join(root, worker)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		roots = append(roots, dir)
	}
	r := &Runtime{cfg: Config{Roots: roots}}
	mainID, branchID := "ws_"+strings.Repeat("2", 32), "ws_"+strings.Repeat("3", 32)
	manifest := repoManifest{PrimaryRemoteURL: seed, DefaultBranch: "main"}
	prepare := func(worker string, rebuild bool) workspaceDisk {
		t.Helper()
		data, err := r.workspaceOperation(t.Context(), Command{Type: "workspace_prepare", Payload: map[string]any{
			"createDirectory": true, "rebuild": rebuild, "repoManifest": manifest,
			"workspace": workspaceDisk{ID: mainID, Name: "Main", Kind: "main", Path: filepath.Join(root, worker, "main")},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return data.(workspaceDisk)
	}
	derive := func(w workspaceDisk, rebuild bool) workspaceDisk {
		t.Helper()
		data, err := r.workspaceOperation(t.Context(), Command{Type: "workspace_derive", Payload: map[string]any{
			"rebuild": rebuild, "workspace": w,
		}})
		if err != nil {
			t.Fatal(err)
		}
		return data.(workspaceDisk)
	}
	old := prepare("worker-old", false)
	w := derive(workspaceDisk{ID: branchID, Kind: "branch", Name: "Branch", OriginPath: old.Path, ParentWorkspaceID: mainID,
		Path: filepath.Join(root, "worker-old", ".aib-workspaces", branchID), BranchName: "ws/rebuild"}, false)
	testArchiveGit(t, seed, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--allow-empty", "-m", "new main")
	replacement := prepare("worker-new", true)
	w.Path = filepath.Join(root, "worker-new", ".aib-workspaces", branchID)
	w.OriginPath = replacement.Path
	rebuilt := derive(w, true)
	if rebuilt.ID != branchID || rebuilt.ParentWorkspaceID != mainID || len(rebuilt.Repos) != 1 ||
		rebuilt.Repos[0].BaseCommit != baseCommit || testArchiveGit(t, rebuilt.Path, "rev-parse", "HEAD") != baseCommit ||
		testArchiveGit(t, replacement.Path, "rev-parse", "HEAD") == baseCommit {
		t.Fatal("workspace rebuild changed the saved branch baseline or failed to materialize the origin")
	}
}
