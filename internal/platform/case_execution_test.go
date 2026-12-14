package platform

import (
	"context"
	"encoding/json"
	"errors"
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

func TestCaseMergeBack(t *testing.T) {
	m3Home(t)
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(root, "repo")
	m3Repo(t, origin)
	git := func(dir string, args ...string) string { return strings.TrimSpace(m1Git(t, dir, args...)) }
	commitFile := func(dir, name, content, msg string) string {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		m3Write(t, path, content)
		git(dir, "add", name)
		head := git(dir, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", git(dir, "write-tree"), "-p", "HEAD", "-m", msg)
		git(dir, "reset", "--soft", head)
		return head
	}
	parseSuccess := func(t *testing.T, res map[string]any) caseMergeBackResult {
		t.Helper()
		if ok, _ := res["ok"].(bool); !ok {
			t.Fatalf("expected ok=true, got %#v", res)
		}
		raw, ok := res["workspaceResult"].(json.RawMessage)
		if !ok {
			t.Fatalf("expected json.RawMessage workspaceResult, got %#v", res["workspaceResult"])
		}
		var out caseMergeBackResult
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	r := &Runtime{ctx: context.Background(), cfg: Config{Roots: []string{root}}}
	base := git(origin, "rev-parse", "HEAD")

	// Prepare case branch and create fast-forward candidate commit.
	caseID := "case_mb1"
	branch := "aib/case-" + caseID
	git(origin, "branch", branch, base)
	wt := filepath.Join(origin, ".aib-worktrees", caseID)
	if err := os.MkdirAll(filepath.Dir(wt), 0700); err != nil {
		t.Fatal(err)
	}
	git(origin, "worktree", "add", wt, branch)
	ffCommit := commitFile(wt, "ff.txt", "hello ff\n", "ff change")
	// Add .aib-worktrees to git exclude so origin stays clean.
	if err := r.excludeGitPath(context.Background(), origin, ".aib-worktrees/"); err != nil {
		t.Fatal(err)
	}

	// Validation errors.
	subdir := filepath.Join(origin, "sub")
	if err := os.MkdirAll(subdir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Command{
		{Type: "case_merge_back", SessionID: "sess_1", Payload: map[string]any{"caseId": caseID, "workspaceId": "ws_1", "cwd": origin, "branch": branch, "candidateCommit": ffCommit}},
		{Type: "case_merge_back", Payload: map[string]any{"caseId": "bad_id", "workspaceId": "ws_1", "cwd": origin, "branch": "aib/case-bad_id", "candidateCommit": ffCommit}},
		{Type: "case_merge_back", Payload: map[string]any{"caseId": caseID, "workspaceId": "ws_1", "cwd": origin, "branch": "main", "candidateCommit": ffCommit}},
		{Type: "case_merge_back", Payload: map[string]any{"caseId": caseID, "workspaceId": "ws_1", "cwd": origin, "branch": branch, "candidateCommit": "notasha"}},
		{Type: "case_merge_back", Payload: map[string]any{"caseId": caseID, "workspaceId": "ws_1", "cwd": origin, "branch": branch, "candidateCommit": ffCommit, "strategy": "rebase"}},
		{Type: "case_merge_back", Payload: map[string]any{"caseId": caseID, "workspaceId": "ws_1", "cwd": origin, "branch": branch, "candidateCommit": ffCommit, "extra": 1}},
		{Type: "case_merge_back", Payload: map[string]any{"caseId": caseID, "workspaceId": "ws_1", "cwd": subdir, "branch": branch, "candidateCommit": ffCommit}},
	} {
		if res := r.runCaseMergeBack(bad); res["ok"] != false {
			t.Fatalf("expected validation failure for %#v, got %#v", bad, res)
		}
	}
	if err := os.Remove(subdir); err != nil {
		t.Fatal(err)
	}

	// 1. Fast-forward merge.
	cmd := Command{
		Type: "case_merge_back",
		Payload: map[string]any{
			"caseId":          caseID,
			"workspaceId":     "ws_test1",
			"cwd":             origin,
			"branch":          branch,
			"candidateCommit": ffCommit,
		},
	}
	got := parseSuccess(t, r.runCaseMergeBack(cmd))
	if !got.Merged || got.AlreadyMerged || got.Strategy != "ff" || got.HeadCommit != ffCommit || got.BeforeHead != base || got.CandidateCommit != ffCommit || got.TargetBranch != "main" || got.Branch != branch || got.CaseID != caseID || got.WorkspaceID != "ws_test1" {
		t.Fatalf("unexpected ff merge result: %+v", got)
	}
	if git(origin, "rev-parse", "HEAD") != ffCommit {
		t.Fatal("origin HEAD did not advance to ffCommit")
	}

	// 2. Idempotency (alreadyMerged).
	again := parseSuccess(t, r.runCaseMergeBack(cmd))
	if !again.Merged || !again.AlreadyMerged || again.Strategy != "already_merged" || again.BeforeHead != ffCommit || again.HeadCommit != ffCommit {
		t.Fatalf("unexpected idempotent result: %+v", again)
	}

	// 3. 3-way merge when origin has diverged cleanly.
	originHead := commitFile(origin, "origin_only.txt", "origin\n", "origin change")
	caseCommit2 := commitFile(wt, "case_only.txt", "case\n", "case change")
	cmd.Payload["candidateCommit"] = caseCommit2
	threeWay := parseSuccess(t, r.runCaseMergeBack(cmd))
	if !threeWay.Merged || threeWay.AlreadyMerged || threeWay.Strategy != "merge" || threeWay.BeforeHead != originHead || threeWay.HeadCommit == caseCommit2 || threeWay.HeadCommit == originHead {
		t.Fatalf("unexpected 3-way merge result: %+v", threeWay)
	}
	if status := git(origin, "status", "--porcelain=v1"); status != "" {
		t.Fatalf("origin dirty after 3-way merge: %s", status)
	}

	// 4. Explicit --no-ff (strategy == "merge") even when fast-forwardable.
	git(wt, "merge", "--ff-only", threeWay.HeadCommit)
	noFFCommit := commitFile(wt, "noff.txt", "noff\n", "noff change")
	cmd.Payload["candidateCommit"] = noFFCommit
	cmd.Payload["strategy"] = "merge"
	noFF := parseSuccess(t, r.runCaseMergeBack(cmd))
	if !noFF.Merged || noFF.AlreadyMerged || noFF.Strategy != "merge" || noFF.HeadCommit == noFFCommit {
		t.Fatalf("unexpected no-ff merge result: %+v", noFF)
	}
	delete(cmd.Payload, "strategy")

	// 5. ORIGIN_DIRTY check.
	m3Write(t, filepath.Join(origin, "untracked.tmp"), "dirty\n")
	dirtyRes := r.runCaseMergeBack(cmd)
	if dirtyRes["ok"] != false {
		t.Fatalf("expected ORIGIN_DIRTY failure, got %#v", dirtyRes)
	}
	dirtyWS, ok := dirtyRes["workspaceResult"].(map[string]any)
	if !ok || dirtyWS["code"] != "ORIGIN_DIRTY" {
		t.Fatalf("expected ORIGIN_DIRTY code, got %#v", dirtyRes)
	}
	if err := os.Remove(filepath.Join(origin, "untracked.tmp")); err != nil {
		t.Fatal(err)
	}

	// 6. MERGE_CONFLICT with multiple files, sorted conflictFiles, and clean abort.
	git(wt, "merge", "--ff-only", noFF.HeadCommit)
	m3Write(t, filepath.Join(origin, "b.txt"), "origin b\n")
	m3Write(t, filepath.Join(origin, "a.txt"), "origin a\n")
	git(origin, "add", "a.txt", "b.txt")
	conflictOriginHead := git(origin, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", git(origin, "write-tree"), "-p", "HEAD", "-m", "origin conflict")
	git(origin, "reset", "--soft", conflictOriginHead)

	m3Write(t, filepath.Join(wt, "b.txt"), "case b\n")
	m3Write(t, filepath.Join(wt, "a.txt"), "case a\n")
	git(wt, "add", "a.txt", "b.txt")
	conflictCaseHead := git(wt, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", git(wt, "write-tree"), "-p", "HEAD", "-m", "case conflict")
	git(wt, "reset", "--soft", conflictCaseHead)

	cmd.Payload["candidateCommit"] = conflictCaseHead
	conflictRes := r.runCaseMergeBack(cmd)
	if conflictRes["ok"] != false {
		t.Fatalf("expected MERGE_CONFLICT failure, got %#v", conflictRes)
	}
	conflictWS, ok := conflictRes["workspaceResult"].(map[string]any)
	if !ok || conflictWS["code"] != "MERGE_CONFLICT" {
		t.Fatalf("expected MERGE_CONFLICT code, got %#v", conflictRes)
	}
	details, ok := conflictWS["details"].(map[string]any)
	if !ok {
		t.Fatalf("expected conflict details, got %#v", conflictWS)
	}
	files, ok := details["conflictFiles"].([]string)
	if !ok || strings.Join(files, ",") != "a.txt,b.txt" {
		t.Fatalf("expected sorted conflictFiles [a.txt b.txt], got %#v", details["conflictFiles"])
	}
	if details["branch"] != branch || details["targetBranch"] != "main" || details["beforeHead"] != conflictOriginHead || details["candidateCommit"] != conflictCaseHead {
		t.Fatalf("unexpected conflict details: %#v", details)
	}
	// Verify repo was aborted cleanly with no MERGE_HEAD and no dirty status.
	if status := git(origin, "status", "--porcelain=v1", "--untracked-files=all"); status != "" {
		t.Fatalf("origin not clean after conflict abort: %s", status)
	}
	if _, err := runGit(context.Background(), origin, nil, nil, "rev-parse", "-q", "--verify", "MERGE_HEAD"); err == nil {
		t.Fatal("MERGE_HEAD still present after conflict abort")
	}
	if git(origin, "rev-parse", "HEAD") != conflictOriginHead {
		t.Fatal("origin HEAD changed despite conflict abort")
	}
}

func TestCleanupCaseWorktree(t *testing.T) {
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(root, "repo")
	if err := os.MkdirAll(origin, 0o755); err != nil {
		t.Fatal(err)
	}
	git := func(dir string, args ...string) string {
		t.Helper()
		out, err := runGit(context.Background(), dir, nil, nil, args...)
		if err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, out)
		}
		return strings.TrimSpace(out)
	}
	git(origin, "init", "-b", "main")
	m3Write(t, filepath.Join(origin, "README.md"), "base\n")
	git(origin, "add", "README.md")
	git(origin, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-m", "init")

	r := &Runtime{ctx: context.Background(), cfg: Config{Roots: []string{root}}, sessions: map[string]*ownedSession{}}

	// 1. Clean a Case worker session worktree with branch aib/case-<caseId>.
	caseID := "case_gc1"
	sessID := "session_case_gc1_1"
	branch := "aib/case-" + caseID
	wtWorker := filepath.Join(origin, ".aib-worktrees", sessID)
	git(origin, "branch", branch)
	git(origin, "worktree", "add", wtWorker, branch)

	err = r.cleanupGitWorktree(Command{
		ID:   "cmd_gc_worker",
		Type: "worktree_cleanup",
		Payload: map[string]any{
			"targetSessionId": sessID,
			"cwd":             wtWorker,
			"branch":          branch,
			"force":           true,
		},
	})
	if err != nil {
		t.Fatalf("cleanup case worker worktree failed: %v", err)
	}
	if _, statErr := os.Stat(wtWorker); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected worker worktree removed, stat err=%v", statErr)
	}
	if got := git(origin, "branch", "--list", branch); got != "" {
		t.Fatalf("expected case branch deleted, got %q", got)
	}

	// 2. Repeat cleanup on already-removed Case worktree is idempotent.
	err = r.cleanupGitWorktree(Command{
		ID:   "cmd_gc_worker_again",
		Type: "worktree_cleanup",
		Payload: map[string]any{
			"targetSessionId": sessID,
			"cwd":             wtWorker,
			"branch":          branch,
			"force":           true,
		},
	})
	if err != nil {
		t.Fatalf("idempotent cleanup of missing case worktree failed: %v", err)
	}

	// 3. Clean a prepared parent Case worktree (<origin>/.aib-worktrees/<caseId>).
	parentID := "case_parent_gc"
	parentBranch := "aib/case-" + parentID
	wtParent := filepath.Join(origin, ".aib-worktrees", parentID)
	git(origin, "branch", parentBranch)
	git(origin, "worktree", "add", wtParent, parentBranch)
	err = r.cleanupGitWorktree(Command{
		ID:   "cmd_gc_parent",
		Type: "worktree_cleanup",
		Payload: map[string]any{
			"targetSessionId": parentID,
			"cwd":             wtParent,
			"branch":          parentBranch,
			"force":           true,
		},
	})
	if err != nil {
		t.Fatalf("cleanup prepared parent case worktree failed: %v", err)
	}
	if _, statErr := os.Stat(wtParent); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected parent worktree removed, stat err=%v", statErr)
	}
	if got := git(origin, "branch", "--list", parentBranch); got != "" {
		t.Fatalf("expected parent case branch deleted, got %q", got)
	}

	// 4. Reject non-aib branch or primary repository path.
	if err := r.cleanupGitWorktree(Command{
		ID:   "cmd_gc_bad_branch",
		Type: "worktree_cleanup",
		Payload: map[string]any{
			"targetSessionId": parentID,
			"cwd":             origin,
			"branch":          "main",
			"force":           true,
		},
	}); err == nil {
		t.Fatal("expected rejection for non-aib branch")
	}
}
