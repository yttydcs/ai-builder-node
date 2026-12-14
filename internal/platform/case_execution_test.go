package platform

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCaseExecutionMergeAndDiff(t *testing.T) {
	m3Home(t)
	origin, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m3Repo(t, origin)
	git := func(args ...string) string { return strings.TrimSpace(m1Git(t, origin, args...)) }
	base := git("rev-parse", "HEAD")
	git("mv", "file.txt", "new.txt")
	child := git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", git("write-tree"), "-p", base, "-m", "accepted")
	git("reset", "--hard", base)
	r := &Runtime{ctx: context.Background(), cfg: Config{Roots: []string{origin}}}
	x := caseExecution{"case_parent", 1, 2, "verify"}
	prepare := Command{Type: "case_prepare", Payload: map[string]any{"caseExecution": x, "workspaceId": "workspace_test", "cwd": origin}}
	dir := filepath.Join(origin, ".aib-worktrees", x.CaseID)
	for range 2 {
		g, err := r.caseGit(prepare)
		if err != nil || !g.Clean || g.Base != base || g.Head != base || g.Branch != "aib/case-case_parent" || g.Execution != x || g.WorkspaceID != "workspace_test" {
			t.Fatal(g, err)
		}
	}
	if status := m1Git(t, origin, "status", "--porcelain"); strings.TrimSpace(status) != "" {
		t.Fatal(status)
	}
	c := Command{Type: "case_merge", Payload: map[string]any{"caseExecution": x, "workspaceId": "workspace_test", "cwd": dir, "expectedHead": base, "candidateCommit": child}}
	c.SessionID = "session_wrong"
	if _, err := r.caseGit(c); err == nil {
		t.Fatal("accepted session-level merge")
	}
	c.SessionID = ""
	g, err := r.caseGit(c)
	if err != nil || g.Head == child || g.Child != child || g.Before != base {
		t.Fatal(g, err)
	}
	if retry, err := r.caseGit(c); err != nil || retry.Head != g.Head {
		t.Fatal(retry, err)
	}
	c.Payload["expectedHead"] = strings.Repeat("a", 40)
	if _, err = r.caseGit(c); err == nil {
		t.Fatal("stale expectedHead")
	}
	c.Type = "git_diff"
	delete(c.Payload, "expectedHead")
	c.Payload["baseCommit"] = base
	c.Payload["candidateCommit"] = g.Head
	d, err := r.caseGit(c)
	if err != nil || len(d.Hash) != 64 || strings.Join(d.Paths, ",") != "file.txt,new.txt" {
		t.Fatal(d, err)
	}
	m3Write(t, filepath.Join(dir, "new.txt"), "dirty")
	if _, err = r.caseGit(c); err == nil {
		t.Fatal("accepted dirty checkout")
	}
	if git("rev-parse", "main") != base {
		t.Fatal("main changed")
	}
}
func TestCaseMergeConflictRetry(t *testing.T) {
	m3Home(t)
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "repo")
	m3Repo(t, dir)
	r := &Runtime{ctx: context.Background(), cfg: Config{Roots: []string{root}}}
	git := func(dir string, args ...string) string { return strings.TrimSpace(m1Git(t, dir, args...)) }
	base := git(dir, "rev-parse", "HEAD")
	makeHead := func(path, text string) string {
		m3Write(t, filepath.Join(path, "file.txt"), text+"\n")
		git(path, "add", "file.txt")
		head := git(path, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", git(path, "write-tree"), "-p", "HEAD", "-m", text)
		git(path, "reset", "--soft", head)
		return head
	}
	x := caseExecution{"case_child", 1, 1, "implement"}
	open := Command{SessionID: "session_first", Payload: map[string]any{"caseExecution": x, "cwd": dir, "caseGitRef": base}}
	old, _, err := r.createWorktree(open)
	if err != nil {
		t.Fatal(err)
	}
	candidate := makeHead(old, "child")
	git(dir, "switch", "-c", "aib/case-case_parent")
	head := makeHead(dir, "parent")
	merge := Command{Type: "case_merge", Payload: map[string]any{"caseExecution": caseExecution{"case_parent", 1, 2, "verify"}, "workspaceId": "workspace_test", "cwd": dir, "expectedHead": head, "candidateCommit": candidate}}
	g, err := r.caseGit(merge)
	if err != nil || !g.Clean || g.Head != head || strings.Join(g.ConflictFiles, ",") != "file.txt" {
		t.Fatal(g, err)
	}
	x.Attempt++
	x.LeaseEpoch++
	open.SessionID = "session_retry"
	open.Payload["caseExecution"] = x
	open.Payload["caseGitRef"] = head
	open.Payload["caseConflictHead"] = candidate
	next, _, err := r.createWorktree(open)
	if err != nil {
		t.Fatal(err)
	}
	if next == old || git(next, "rev-parse", "HEAD") != head || git(old, "rev-parse", "HEAD") != candidate {
		t.Fatal("wrong retry worktree")
	}
	resolved := makeHead(next, "resolved")
	x.LeaseEpoch++
	x.NodeID = "inspect"
	open.SessionID = "session_inspect"
	open.Payload["caseExecution"] = x
	delete(open.Payload, "caseConflictHead")
	open.Payload["caseCandidate"] = resolved
	review, _, err := r.createWorktree(open)
	if err != nil || git(review, "rev-parse", "HEAD") != resolved {
		t.Fatal("review lost resolved commit", err)
	}
	merge.Payload["candidateCommit"] = resolved
	if g, err = r.caseGit(merge); err != nil || g.Head == head || len(g.ConflictFiles) > 0 {
		t.Fatal(g, err)
	}
}
func TestCaseExecutionWire(t *testing.T) {
	if _, err := executionOf(Command{}); err != nil {
		t.Fatal(err)
	}
	for _, x := range []any{nil, caseExecution{"case_x", 1, 0, "n"}, caseExecution{"case_x", 1, 1, "../"}} {
		if _, err := executionOf(Command{Payload: map[string]any{"caseExecution": x}}); err == nil {
			t.Fatal(x)
		}
	}
}
func TestAIBAutomationRuntime(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "asess_"+strings.Repeat("a", 32))
	t.Setenv("AIB_RUNTIME_RELAY_KEY", "")
	requests := make(chan string, 5)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.URL.RequestURI()
		if r.Method == "POST" {
			var obj map[string]any
			if json.NewDecoder(r.Body).Decode(&obj) != nil || obj["baseVersion"] != float64(2) || r.Header.Get("Idempotency-Key") == "" {
				t.Error("missing body or idempotency key")
			}
		}
		io.WriteString(w, "{}")
	}))
	defer srv.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", srv.URL)
	for _, action := range []string{"discover", "validate", "dry-run", "apply"} {
		args := []string{"automation", action}
		if action != "discover" {
			args = append(args, "--file", "-")
		}
		if err := RunAIB(t.Context(), args, strings.NewReader(`{"baseVersion":2,"changes":{}}`), io.Discard); err != nil {
			t.Fatal(err)
		}
		if got := <-requests; got != "/api/v1/runtime/automation/"+action {
			t.Fatal(got)
		}
	}
	if err := RunAIB(t.Context(), []string{"automation", "rollback", "--target-version", "1", "--expected-version", "2"}, nil, io.Discard); err == nil {
		t.Fatal("runtime rollback")
	}
}

func TestCaseAccountExecution(t *testing.T) {
	p := map[string]any{"action": "push", "operationId": "op", "harnessId": "codex", "accountId": "a", "accountVersion": 2, "caseExecution": caseExecution{"case_x", 1, 1, "work"}}
	if _, err := decodeAccountSyncRequest(p); err != nil {
		t.Fatal(err)
	}
	r := &Runtime{cfg: Config{Harnesses: []HarnessConfig{{ID: "codex"}}}, sessions: map[string]*ownedSession{"s": {harnessID: "codex"}}}
	if _, err := r.accountSync(Command{Payload: p}); err == nil || !strings.Contains(err.Error(), "idle harness") {
		t.Fatal(err)
	}
	p["action"] = "clear"
	if _, err := decodeAccountSyncRequest(p); err == nil {
		t.Fatal("case accepted clear")
	}
}

func TestAIBAutomationHumanRollback(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "amem_"+strings.Repeat("c", 32))
	t.Setenv("AIB_RUNTIME_RELAY_KEY", "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Scope                          struct{ Scope, ID string }
			TargetVersion, ExpectedVersion int
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil || r.URL.Path != "/api/v1/automation/rollback" || body.Scope.ID != "p" || body.Scope.Scope != "project" || body.TargetVersion != 1 || body.ExpectedVersion != 2 {
			t.Error(r.URL, body)
		}
		io.WriteString(w, "{}")
	}))
	defer srv.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", srv.URL)
	if err := RunAIB(t.Context(), []string{"automation", "rollback", "--project", "p", "--target-version", "1", "--expected-version", "2"}, nil, io.Discard); err != nil {
		t.Fatal(err)
	}
}

func TestCasePreparePathsAndScript(t *testing.T) {
	m3Home(t)
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(root, "repo")
	m3Repo(t, origin)
	base := strings.TrimSpace(m1Git(t, origin, "rev-parse", "HEAD"))
	x := caseExecution{"case_prepare", 1, 1, "verify"}
	container := filepath.Join(origin, ".aib-worktrees")
	target := filepath.Join(container, "nested", "parent")
	launch := scriptLaunch{Runtime: "python", ExecMode: "inline", CaseExecution: &x, CandidateCommit: base, Cwd: target, Code: "import os; assert os.path.isfile('file.txt')"}
	r, script := scriptNodeFixture(t, root, &launch)
	p := map[string]any{"caseExecution": x, "workspaceId": "workspace_test", "cwd": origin, "baseCommit": base}
	c := Command{Type: "case_prepare", Payload: p}
	for _, bad := range []string{container, origin, filepath.Join(root, "outside"), filepath.Join(origin, ".aib-worktrees-other", "parent"), "relative"} {
		p["worktreeDir"] = bad
		if _, err := r.caseGit(c); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
	if err := os.MkdirAll(container, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(container, "link")
	if os.Symlink(root, link) == nil {
		p["worktreeDir"] = filepath.Join(link, "escape")
		if _, err := r.caseGit(c); err == nil {
			t.Fatal("accepted symlink escape")
		}
	}
	p["worktreeDir"] = target
	if _, err := r.caseGit(c); err != nil {
		t.Fatal(err)
	}
	p["worktreePath"], p["branch"], p["candidateCommit"], p["baseCommit"] = filepath.ToSlash(target), "aib/case-"+x.CaseID, "", ""
	if _, err := r.caseGit(c); err == nil {
		t.Fatal("accepted two worktree paths")
	}
	delete(p, "worktreeDir")
	if g, err := r.caseGit(c); err != nil || g.Head != base {
		t.Fatal(g, err)
	}
	p["branch"] = "main"
	if _, err := r.caseGit(c); err == nil {
		t.Fatal("accepted incorrect branch")
	}
	if _, _, _, err := scriptInterpreter("python"); err != nil {
		t.Skip("Python unavailable")
	}
	script.Payload["caseExecution"] = x
	if err := r.dispatch(script); err != nil {
		t.Fatal(err)
	}
	events := waitScriptNode(t, r, scriptTerminalEvent)
	if last := events[len(events)-1]; last.Status != "succeeded" || last.CommitSHA != base {
		t.Fatal(events)
	}
}
