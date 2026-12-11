package platform

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestCaseGitDiffUsesPinnedBaseline(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("Git is unavailable")
	}
	ctx := context.Background()
	dir, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	git := func(in string, args ...string) string {
		t.Helper()
		out, err := runGit(ctx, dir, nil, strings.NewReader(in), args...)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(out)
	}
	put := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git("", "init", "--initial-branch=main")
	put("modified_test.go", "baseline\n")
	put("deleted_test.go", "baseline\n")
	put("claimed_test.go", "baseline\n")
	git("", "add", "--all")
	tree := git("", "write-tree")
	base := git("baseline\n", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", tree)
	git("", "update-ref", "refs/heads/main", base)
	put("modified_test.go", "changed\n")
	if err := os.Remove(filepath.Join(dir, "deleted_test.go")); err != nil {
		t.Fatal(err)
	}
	put("new_test.go", "new test\n")
	git("", "add", "--all")
	tree = git("", "write-tree")
	candidate := git("candidate\n", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", tree, "-p", base)
	// Compare the reported commit even after the workspace has returned to the baseline.
	git("", "reset", "--hard", base)
	git("", "update-ref", "refs/heads/candidate", candidate)
	r := &Runtime{cfg: Config{Roots: []string{dir}}, ctx: ctx}
	result, err := r.gitDiff(Command{Type: "git_diff", Payload: map[string]any{"cwd": dir, "caseBases": map[string]string{".": base},
		"candidateBranch": "candidate", "reportedPaths": []string{"new_test.go", "claimed_test.go"}}})
	if err != nil {
		t.Fatal(err)
	}
	if result.CandidateCommit != candidate || !reflect.DeepEqual(*result.BaselineChanges, []string{"deleted_test.go", "modified_test.go"}) ||
		!reflect.DeepEqual(*result.ReportedBaselineFiles, []string{"claimed_test.go"}) {
		t.Fatal(*result.BaselineChanges, *result.ReportedBaselineFiles)
	}
}

func TestCaseWorktreeChecksOutSharedBranchInEachRepository(t *testing.T) {
	m3Home(t)
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "workspace")
	repos := []string{"backend", "dashboard", "fixtures"}
	for _, name := range repos {
		m3Repo(t, filepath.Join(source, name))
	}
	for _, name := range repos[:2] {
		repo := filepath.Join(source, name)
		m1Git(t, repo, "switch", "-c", "aib/candidate")
		m3Write(t, filepath.Join(repo, "file.txt"), name+" candidate\n")
		m1Git(t, repo, "add", "file.txt")
		tree := strings.TrimSpace(m1Git(t, repo, "write-tree"))
		commit := strings.TrimSpace(m1Git(t, repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", tree, "-p", "HEAD", "-m", "candidate"))
		m1Git(t, repo, "update-ref", "refs/heads/aib/candidate", commit)
		m1Git(t, repo, "reset", "--hard", commit)
		m1Git(t, repo, "switch", "main")
	}
	r := &Runtime{cfg: Config{Roots: []string{root}}, ctx: context.Background()}
	for _, ref := range []string{"refs/heads/aib/candidate", "aib/candidate"} {
		t.Run(ref, func(t *testing.T) {
			if !caseWorktreeRef(ref) {
				t.Fatal("valid case branch was rejected")
			}
			id := "session_review_" + strings.ReplaceAll(ref, "/", "_")
			cwd, _, err := r.createWorktree(Command{SessionID: id, Payload: map[string]any{"cwd": source, "caseGitRef": ref}})
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range repos {
				want := "original\n"
				if name != "fixtures" {
					want = name + " candidate\n"
				}
				if got, err := os.ReadFile(filepath.Join(cwd, name, "file.txt")); err != nil || string(got) != want {
					t.Fatalf("%s checkout = %q, want %q (%v)", name, got, want, err)
				}
				if got := strings.TrimSpace(m1Git(t, filepath.Join(source, name), "branch", "--show-current")); got != "main" {
					t.Fatalf("source checkout moved to %q", got)
				}
			}
		})
	}
}

func TestCaseDiagnosisStartsInRootWorktreeAndConfiguredSubdirectory(t *testing.T) {
	m3Home(t)
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(root, "repo")
	m3Repo(t, repo)
	subdir := filepath.Join(repo, "subdir")
	if err := os.Mkdir(subdir, 0700); err != nil {
		t.Fatal(err)
	}
	r := m3Runtime(t, root)
	for _, tc := range []struct {
		id, from, want string
		worktree       bool
	}{
		{"session_handoff", repo, filepath.Join(root, ".aib-worktrees", "repo-session_handoff"), true},
		{"session_signal", subdir, subdir, false},
	} {
		c := Command{SessionID: tc.id, Payload: map[string]any{
			"harnessId": "peer", "cwd": tc.from, "caseId": "case_" + tc.id,
			"runtimeEndpoint": "https://controller.test", "sessionToken": "asess_" + strings.Repeat("a", 32),
			"worktree": tc.worktree, "worktreeIfGit": tc.worktree,
		}}
		if err := r.open(c); err != nil {
			t.Fatal(tc.id, err)
		}
		if got := r.sessions[c.SessionID].cwd; got != tc.want {
			t.Fatalf("%s cwd=%s, want %s", tc.id, got, tc.want)
		}
	}
}
