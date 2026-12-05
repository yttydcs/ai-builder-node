package platform

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func fileSearchFixture(t *testing.T, gitRoot bool) (*Runtime, string) {
	t.Helper()
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if gitRoot {
		m1Git(t, root, "init", "-b", "main")
	}
	return &Runtime{cfg: Config{Roots: []string{root}}, ctx: context.Background()}, root
}
func writeWorkspaceFixture(t *testing.T, root, path string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(path))
	if err := os.MkdirAll(filepath.Dir(full), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
}
func workspacePaths(files []WorkspaceFileEntry) []string {
	var out []string
	for _, entry := range files {
		out = append(out, entry.Path)
	}
	return out
}

func TestWorkspaceFilesGitNestedRepositoriesIgnoreAndOrdering(t *testing.T) {
	for _, gitRoot := range []bool{false, true} {
		t.Run(fmt.Sprint(gitRoot), func(t *testing.T) {
			r, root := fileSearchFixture(t, gitRoot)
			for _, path := range []string{"README.md", "docs/guide.md", "src/composer.tsx", "src/components/panel.tsx", "node_modules/ignored.js", "dist/ignored.js", "worktrees/ignored.go"} {
				writeWorkspaceFixture(t, root, path)
			}
			if err := os.WriteFile(filepath.Join(root, ".gitignore"), []byte("node_modules/\ndist/\nworktrees/\nrepo/\n"), 0600); err != nil {
				t.Fatal(err)
			}
			sub := filepath.Join(root, "repo", "backend")
			if err := os.MkdirAll(sub, 0700); err != nil {
				t.Fatal(err)
			}
			m1Git(t, sub, "init", "-b", "main")
			writeWorkspaceFixture(t, sub, "main.go")
			m1Git(t, sub, "add", "main.go")
			writeWorkspaceFixture(t, sub, "src/untracked.go")
			writeWorkspaceFixture(t, sub, "cache/ignored.go")
			if err := os.WriteFile(filepath.Join(sub, ".gitignore"), []byte("cache/\n"), 0600); err != nil {
				t.Fatal(err)
			}
			result, err := r.workspaceFiles(Command{Payload: map[string]any{"cwd": root}})
			if err != nil {
				t.Fatal(err)
			}
			found := map[string]bool{}
			for _, entry := range result.Files {
				found[entry.Path] = entry.IsDir
				if strings.Contains(entry.Path, "ignored") || strings.Contains(entry.Path, ".git/") {
					t.Fatal("listed ignored entry", entry)
				}
			}
			for _, path := range []string{"README.md", "src/composer.tsx", "repo/backend/main.go", "repo/backend/src/untracked.go"} {
				if isDir, ok := found[path]; !ok || isDir {
					t.Fatal("missing file", path, found)
				}
			}
			for _, path := range []string{"src", "src/components", "repo", "repo/backend", "repo/backend/src"} {
				if !found[path] {
					t.Fatal("missing parent directory", path, found)
				}
			}
			for _, query := range []string{"COMP", `s\comp`, "r/b/mg"} {
				response, err := r.workspaceFiles(Command{Payload: map[string]any{"cwd": root, "query": query}})
				if err != nil || len(response.Files) == 0 {
					t.Fatal(query, response, err)
				}
				for _, entry := range response.Files {
					if workspaceFileRank(entry.Path, strings.ToLower(strings.ReplaceAll(query, `\`, "/"))) < 0 {
						t.Fatal("nonmatching result", entry)
					}
				}
			}
			limited, err := r.workspaceFiles(Command{Payload: map[string]any{"cwd": root, "limit": 2.0}})
			if err != nil || len(limited.Files) != 2 || !limited.Truncated || !reflect.DeepEqual(limited.Files, result.Files[:2]) {
				t.Fatal(limited, err)
			}
		})
	}
}

func TestWorkspaceFilesFuzzyRanking(t *testing.T) {
	r, root := fileSearchFixture(t, true)
	for _, path := range []string{"src/comp", "companion.go", "a-comp.go", "folder-comp/plain.go", "c/o/m/p/fuzzy.go", "other.go"} {
		writeWorkspaceFixture(t, root, path)
	}
	response, err := r.workspaceFiles(Command{Payload: map[string]any{"cwd": root, "query": "comp", "limit": 100}})
	if err != nil {
		t.Fatal(err)
	}
	files := []string{}
	lastRank := -1
	for _, entry := range response.Files {
		rank := workspaceFileRank(entry.Path, "comp")
		if rank < lastRank {
			t.Fatal("rank out of order", response)
		}
		lastRank = rank
		if !entry.IsDir {
			files = append(files, entry.Path)
		}
	}
	want := []string{"src/comp", "companion.go", "a-comp.go", "folder-comp/plain.go", "c/o/m/p/fuzzy.go"}
	if !reflect.DeepEqual(files, want) {
		t.Fatal(files, want)
	}
	response, err = r.workspaceFiles(Command{Payload: map[string]any{"cwd": root, "query": "nothing matches"}})
	if err != nil || len(response.Files) != 0 || response.Truncated {
		t.Fatal(response, err)
	}
}

func TestWorkspaceFilesScopeSymlinksAndValidation(t *testing.T) {
	r, root := fileSearchFixture(t, false)
	writeWorkspaceFixture(t, root, "project/src/main.go")
	writeWorkspaceFixture(t, root, "sibling/secret.go")
	scope := filepath.Join(root, "project")
	for _, payload := range []map[string]any{{"cwd": root, "scopeCwd": scope, "projectId": "project_x"}, {"cwd": root, "projectId": "project_x"}, {"cwd": t.TempDir()}, {"cwd": true}, {"cwd": root, "query": true}, {"cwd": root, "query": strings.Repeat("q", 257)}, {"cwd": root, "limit": 1.5}, {"cwd": root, "limit": "2"}, {"cwd": root, "unexpected": true}} {
		if _, err := r.workspaceFiles(Command{Payload: payload}); err == nil {
			t.Fatal("accepted invalid file query", payload)
		}
	}
	result, err := r.workspaceFiles(Command{Payload: map[string]any{"cwd": scope, "scopeCwd": scope, "projectId": "project_x"}})
	if err != nil || strings.Contains(fmt.Sprint(result), "secret") {
		t.Fatal(result, err)
	}
	outside := t.TempDir()
	writeWorkspaceFixture(t, outside, "secret.go")
	if err := os.Symlink(outside, filepath.Join(scope, "escape")); err != nil {
		t.Logf("symlink unavailable: %v", err)
		return
	}
	result, err = r.workspaceFiles(Command{Payload: map[string]any{"cwd": scope}})
	if err != nil || strings.Contains(fmt.Sprint(result), "escape") {
		t.Fatal("symlink escaped", result, err)
	}
	if _, err := r.workspaceFiles(Command{Payload: map[string]any{"cwd": filepath.Join(scope, "escape")}}); err == nil {
		t.Fatal("escaped cwd accepted")
	}
	input := codexAttachmentInput(scope, PromptInput{Text: "read", FileReferences: []string{"src/main.go", "src", "escape/secret.go", "missing", "../sibling/secret.go"}})
	if len(input) != 3 {
		t.Fatal("unsafe or missing native mention", input)
	}
}

func TestWorkspaceFilesSessionlessDurableDispatch(t *testing.T) {
	r, root := fileSearchFixture(t, false)
	writeWorkspaceFixture(t, root, "main.go")
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), "http://localhost")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Enroll("machine_files", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx = ctx
	r.store = store
	r.queues = map[string]chan Command{}
	r.fatal = make(chan error, 1)
	defer func() { cancel(); r.wg.Wait() }()
	c := Command{ID: "command_files", MachineID: "machine_files", Type: "workspace_files", Payload: map[string]any{"cwd": root}}
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		store.mu.Lock()
		record := store.data.Commands[c.ID]
		store.mu.Unlock()
		if record.Complete {
			if record.Result["ok"] != true || record.Result["workspaceFiles"] == nil || record.InspectionAt == 0 {
				t.Fatal(record)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("workspace_files command did not complete")
}

func TestWorkspaceFilesLargeGitListingAndQueryBeyondDefaultLimit(t *testing.T) {
	r, root := fileSearchFixture(t, true)
	prefix := strings.Repeat("x", 200)
	for i := 0; i < 2602; i++ {
		writeWorkspaceFixture(t, root, fmt.Sprintf("%s_%04d.go", prefix, i))
	}
	result, err := r.workspaceFiles(Command{Payload: map[string]any{"cwd": root}})
	if err != nil || len(result.Files) != 1000 || !result.Truncated {
		t.Fatal(len(result.Files), result.Truncated, err)
	}
	result, err = r.workspaceFiles(Command{Payload: map[string]any{"cwd": root, "limit": 9999.0}})
	if err != nil || len(result.Files) != 2500 || !result.Truncated {
		t.Fatal(len(result.Files), result.Truncated, err)
	}
	result, err = r.workspaceFiles(Command{Payload: map[string]any{"cwd": root, "query": "2601.go"}})
	if err != nil || len(result.Files) != 1 || result.Truncated || !strings.HasSuffix(result.Files[0].Path, "2601.go") {
		t.Fatal(result, err)
	}
}
