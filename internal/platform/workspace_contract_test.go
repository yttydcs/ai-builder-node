package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const wsFixtureParent = "ws_00000000000000000000000000000001"
const wsFixtureBranch = "ws_00000000000000000000000000000002"

func writeFirstClassWorkspaceFixture(t *testing.T, path, value string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}
}

func initWorkspaceFixture(t *testing.T, repo string) string {
	t.Helper()
	writeFirstClassWorkspaceFixture(t, filepath.Join(repo, "tracked.txt"), "base\n")
	testArchiveGit(t, repo, "init", "-b", "main")
	testArchiveGit(t, repo, "config", "core.autocrlf", "false")
	testArchiveGit(t, repo, "config", "user.name", "Workspace Test")
	testArchiveGit(t, repo, "config", "user.email", "workspace@example.test")
	return reviewArchiveCommit(t, repo, "base commit")
}

func requireWorkspaceFile(t *testing.T, root, name, want string) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
	if err != nil || string(got) != want {
		t.Fatalf("%s got %q, wanted %q (%v)", name, got, want, err)
	}
}

func workspaceFixture(t *testing.T) (*Runtime, workspaceDisk) {
	t.Helper()
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(root, "origin")
	if err := os.Mkdir(origin, 0700); err != nil {
		t.Fatal(err)
	}
	return &Runtime{cfg: Config{Roots: []string{root}}}, workspaceDisk{ID: wsFixtureBranch, Name: "Feature", Kind: "branch", Path: filepath.Join(root, ".aib-workspaces", wsFixtureBranch), OriginPath: origin, ParentWorkspaceID: wsFixtureParent, BranchName: "ws/feature"}
}

func callWorkspace(t *testing.T, r *Runtime, kind string, w workspaceDisk, args map[string]any) (any, error) {
	t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	args["workspace"] = w
	return r.workspaceOperation(t.Context(), Command{Type: kind, Payload: args})
}

func TestWorkspaceSingleRepoDeriveDiffMergeAndDelete(t *testing.T) {
	r, w := workspaceFixture(t)
	base := initWorkspaceFixture(t, w.OriginPath)
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.OriginPath, "tracked.txt"), "pending\n")
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.OriginPath, "notes.txt"), "untracked\n")
	result, err := callWorkspace(t, r, "workspace_derive", w, map[string]any{"includeUncommitted": true})
	if err != nil {
		t.Fatal(err)
	}
	w = result.(workspaceDisk)
	if !w.HasGit || len(w.Repos) != 1 || w.Repos[0].BaseCommit != base || w.Repos[0].BaseBranch != "main" || w.Repos[0].RelPath != "." {
		t.Fatalf("invalid lineage: %+v", w)
	}
	requireWorkspaceFile(t, w.Path, "tracked.txt", "pending\n")
	requireWorkspaceFile(t, w.Path, "notes.txt", "untracked\n")
	replayed, err := callWorkspace(t, r, "workspace_derive", w, map[string]any{"includeUncommitted": true})
	if err != nil || replayed.(workspaceDisk).Path != w.Path {
		t.Fatal(replayed, err)
	}

	d, err := callWorkspace(t, r, "workspace_diff", w, nil)
	if err != nil {
		t.Fatal(err)
	}
	diff := d.(workspaceDiff)
	if diff.Clean || !diff.Repos[0].Dirty || !strings.Contains(diff.Repos[0].Diff, "pending") || !strings.Contains(diff.Repos[0].Diff, "notes.txt") {
		t.Fatalf("invalid diff: %+v", diff)
	}
	if _, err := callWorkspace(t, r, "workspace_merge_back", w, nil); !workspaceErrorIs(err, "ORIGIN_DIRTY") {
		t.Fatalf("dirty origin: %v", err)
	}
	testArchiveGit(t, w.OriginPath, "restore", "tracked.txt")
	if err := os.Remove(filepath.Join(w.OriginPath, "notes.txt")); err != nil {
		t.Fatal(err)
	}
	commit := reviewArchiveCommit(t, w.Path, "feature")
	if _, err := callWorkspace(t, r, "workspace_merge_back", w, nil); err != nil {
		t.Fatal(err)
	}
	if got := testArchiveGit(t, w.OriginPath, "rev-parse", "HEAD"); got != commit {
		t.Fatalf("origin HEAD %s", got)
	}
	if _, err := callWorkspace(t, r, "workspace_delete", w, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(w.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("branch still exists", err)
	}
	requireWorkspaceFile(t, w.OriginPath, "tracked.txt", "pending\n")
}

func workspaceErrorIs(err error, code string) bool {
	var failure *workspaceFailure
	return errors.As(err, &failure) && failure.Code == code
}

func TestWorkspaceMultiRepoMergeConflictRollsBack(t *testing.T) {
	r, w := workspaceFixture(t)
	first := filepath.Join(w.OriginPath, "a")
	second := filepath.Join(w.OriginPath, "b")
	firstBase := initWorkspaceFixture(t, first)
	initWorkspaceFixture(t, second)
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.OriginPath, "notes.txt"), "baseline\n")
	result, err := callWorkspace(t, r, "workspace_derive", w, nil)
	if err != nil {
		t.Fatal(err)
	}
	w = result.(workspaceDisk)
	if len(w.Repos) != 2 {
		t.Fatal(w.Repos)
	}
	for _, rel := range []string{"a", "b"} {
		branch := filepath.Join(w.Path, rel)
		writeFirstClassWorkspaceFixture(t, filepath.Join(branch, "tracked.txt"), "branch\n")
		reviewArchiveCommit(t, branch, "branch commit")
	}
	writeFirstClassWorkspaceFixture(t, filepath.Join(second, "tracked.txt"), "origin side\n")
	secondHead := reviewArchiveCommit(t, second, "origin commit")
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.Path, "notes.txt"), "branch notes\n")
	_, err = callWorkspace(t, r, "workspace_merge_back", w, map[string]any{"strategy": "merge", "includeNonGit": true})
	var failure *workspaceFailure
	if !errors.As(err, &failure) || failure.Code != "MERGE_CONFLICT" || failure.Details["relPath"] != "b" || len(failure.Details["files"].([]string)) != 1 {
		t.Fatalf("unstructured conflict: %+v", err)
	}
	for dir, head := range map[string]string{first: firstBase, second: secondHead} {
		if testArchiveGit(t, dir, "rev-parse", "HEAD") != head || testArchiveGit(t, dir, "status", "--porcelain") != "" {
			t.Fatalf("%s was not rolled back", dir)
		}
	}
	requireWorkspaceFile(t, w.OriginPath, "notes.txt", "baseline\n")
}

func TestWorkspaceMergeKeepsIgnoredOriginFile(t *testing.T) {
	r, w := workspaceFixture(t)
	initWorkspaceFixture(t, w.OriginPath)
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.OriginPath, ".gitignore"), "local.txt\n")
	reviewArchiveCommit(t, w.OriginPath, "ignore local settings")
	w, err := r.deriveWorkspace(t.Context(), w, false)
	if err != nil {
		t.Fatal(err)
	}
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.OriginPath, "local.txt"), "user settings\n")
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.Path, "local.txt"), "branch settings\n")
	testArchiveGit(t, w.Path, "add", "-f", "local.txt")
	reviewArchiveCommit(t, w.Path, "add branch settings")
	_, err = mergeWorkspace(t.Context(), w, "ff-only", false, r.cfg.Roots...)
	if err == nil {
		t.Fatal("merge overwrote an ignored origin file")
	}
	requireWorkspaceFile(t, w.OriginPath, "local.txt", "user settings\n")
}

func TestWorkspacePrimaryAndIndependentNestedRepository(t *testing.T) {
	r, w := workspaceFixture(t)
	initWorkspaceFixture(t, w.OriginPath)
	child := filepath.Join(w.OriginPath, "modules", "component")
	initWorkspaceFixture(t, child)
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.OriginPath, ".gitignore"), "/modules/component/\n")
	reviewArchiveCommit(t, w.OriginPath, "ignore independent repository")
	fork, err := r.deriveWorkspace(t.Context(), w, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := workspaceRepoRels(fork); strings.Join(got, ",") != ".,modules/component" {
		t.Fatalf("unexpected repository layout: %v", got)
	}
	derivedChild := filepath.Join(fork.Path, "modules", "component")
	writeFirstClassWorkspaceFixture(t, filepath.Join(derivedChild, "tracked.txt"), "child change\n")
	reviewArchiveCommit(t, derivedChild, "commit in child")
	if _, err := r.workspaceOperation(t.Context(), Command{Type: "workspace_merge_back", Payload: map[string]any{"workspace": fork}}); err != nil {
		t.Fatal(err)
	}
	requireWorkspaceFile(t, child, "tracked.txt", "child change\n")
	raw, err := packSessionArchive(t.Context(), fork.Path, "fixture", "")
	if err != nil {
		t.Fatal(err)
	}
	restored := t.TempDir()
	if _, err := restoreSessionArchive(t.Context(), raw, restored, "fixture", ""); err != nil {
		t.Fatal(err)
	}
	requireWorkspaceFile(t, restored, "modules/component/tracked.txt", "child change\n")
	if _, err := r.workspaceOperation(t.Context(), Command{Type: "workspace_delete", Payload: map[string]any{"workspace": fork}}); err != nil {
		t.Fatal(err)
	}
	requireWorkspaceFile(t, child, "tracked.txt", "child change\n")
}

func TestWorkspaceRejectsChangedFileAndMainDiskDeletion(t *testing.T) {
	r, w := workspaceFixture(t)
	path := filepath.Join(w.OriginPath, "notes.txt")
	writeFirstClassWorkspaceFixture(t, path, "new user edit\n")
	if err := checkWorkspaceFileState(path, workspaceFileFingerprint([]byte("old\n"), 0600)); err == nil {
		t.Fatal("stale file state was accepted")
	}
	w.Kind, w.Path = "main", w.OriginPath
	if _, err := r.deleteWorkspace(t.Context(), w, true); err == nil {
		t.Fatal("main workspace accepted a disk delete")
	}
	requireWorkspaceFile(t, w.Path, "notes.txt", "new user edit\n")
}

func TestWorkspaceDeriveFailureRollsBackEarlierWorktrees(t *testing.T) {
	r, w := workspaceFixture(t)
	first := filepath.Join(w.OriginPath, "a")
	second := filepath.Join(w.OriginPath, "b")
	initWorkspaceFixture(t, first)
	initWorkspaceFixture(t, second)
	testArchiveGit(t, second, "branch", w.BranchName)
	if _, err := callWorkspace(t, r, "workspace_derive", w, nil); err == nil {
		t.Fatal("duplicate branch was accepted")
	}
	if got := testArchiveGit(t, first, "branch", "--list", w.BranchName); got != "" {
		t.Fatalf("leftover branch %q", got)
	}
	if got := testArchiveGit(t, first, "worktree", "list", "--porcelain"); strings.Count(got, "worktree ") != 1 {
		t.Fatal(got)
	}
	if _, err := os.Stat(w.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("leftover workspace", err)
	}
}

func TestWorkspaceNonGitBaselineAndMerge(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	r, w := workspaceFixture(t)
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.OriginPath, "old.txt"), "original\n")
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.OriginPath, "dist", "ignored.txt"), "ignore\n")
	result, err := callWorkspace(t, r, "workspace_derive", w, nil)
	if err != nil {
		t.Fatal(err)
	}
	w = result.(workspaceDisk)
	if w.HasGit {
		t.Fatal("non-Git workspace misclassified")
	}
	requireWorkspaceFile(t, w.Path, "old.txt", "original\n")
	if _, err := os.Stat(filepath.Join(w.Path, "dist")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("copied build output", err)
	}
	if err := os.Remove(filepath.Join(w.Path, "old.txt")); err != nil {
		t.Fatal(err)
	}
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.Path, "new.txt"), "new\n")
	d, err := callWorkspace(t, r, "workspace_diff", w, nil)
	if err != nil || len(d.(workspaceDiff).NonGitChanges) != 2 {
		t.Fatalf("diff %v %v", d, err)
	}
	if _, err := callWorkspace(t, r, "workspace_delete", w, nil); !workspaceErrorIs(err, "WORKSPACE_DIRTY") {
		t.Fatal(err)
	}
	if _, err := callWorkspace(t, r, "workspace_merge_back", w, map[string]any{"includeNonGit": true}); err != nil {
		t.Fatal(err)
	}
	requireWorkspaceFile(t, w.OriginPath, "new.txt", "new\n")
	if _, err := os.Stat(filepath.Join(w.OriginPath, "old.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := callWorkspace(t, r, "workspace_merge_back", w, map[string]any{"includeNonGit": true}); err != nil {
		t.Fatal("non-Git merge retry failed", err)
	}
}

func TestAIBWorkspaceCLIAndRetiredCredentialHelper(t *testing.T) {
	_, w := workspaceFixture(t)
	w.ID, w.Path, w.Kind, w.OriginPath = wsFixtureParent, w.OriginPath, "main", ""
	mux := http.NewServeMux()
	requireHeader := func(r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer synthetic-session" {
			t.Error("missing session credential")
		}
	}
	mux.HandleFunc("GET /api/v1/runtime/workspace", func(out http.ResponseWriter, r *http.Request) {
		requireHeader(r)
		_ = json.NewEncoder(out).Encode(map[string]any{"workspace": w, "gitPushPolicy": "branch_only"})
	})
	mux.HandleFunc("POST /api/v1/runtime/workspace/fork", func(out http.ResponseWriter, r *http.Request) {
		requireHeader(r)
		var in map[string]string
		if json.NewDecoder(r.Body).Decode(&in) != nil || in["name"] != "Next" || in["branchName"] != "ws/next" || r.Header.Get("Idempotency-Key") == "" {
			t.Error("invalid fork request")
		}
		fork := w
		fork.ID, fork.Name = wsFixtureBranch, "Next"
		out.WriteHeader(201)
		_ = json.NewEncoder(out).Encode(map[string]any{"workspace": fork})
	})
	mux.HandleFunc("POST /api/v1/runtime/git-credential", func(out http.ResponseWriter, r *http.Request) {
		requireHeader(r)
		var in map[string]string
		if json.NewDecoder(r.Body).Decode(&in) != nil || in["host"] != "git.example.test" || in["protocol"] != "https" {
			out.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(out).Encode(map[string]string{"username": "scoped", "secret": "synthetic-token"})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	t.Setenv("AIB_SESSION_TOKEN", "synthetic-session")
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"workspace", "info", "--format", "json"}, wsFixtureParent},
		{[]string{"workspace", "diff", "--format", "json"}, `"clean":true`},
		{[]string{"workspace", "fork", "--name", "Next", "--branch", "ws/next"}, wsFixtureBranch},
		{[]string{"git-credential", "get"}, "username=scoped\npassword=synthetic-token\n"},
	} {
		var out bytes.Buffer
		err := RunAIB(t.Context(), test.args, strings.NewReader("protocol=https\nhost=git.example.test\npath=org/repo.git\n\n"), &out)
		if err != nil || !strings.Contains(out.String(), test.want) {
			t.Fatalf("%v: %q, %v", test.args, out.String(), err)
		}
	}
	for _, action := range []string{"capability", "store", "erase"} {
		var out bytes.Buffer
		if err := RunAIB(t.Context(), []string{"git-credential", action}, strings.NewReader("password=synthetic-password\n"), &out); err != nil || out.Len() != 0 {
			t.Fatal(action, err)
		}
	}
	server.Close()
	file := filepath.Join(t.TempDir(), "workspace.json")
	raw, _ := json.Marshal(w)
	writeFirstClassWorkspaceFixture(t, file, string(raw))
	t.Setenv("AIB_WORKSPACE_META_FILE", file)
	var out bytes.Buffer
	if err := RunAIB(t.Context(), []string{"workspace", "info"}, strings.NewReader(""), &out); err != nil || !strings.Contains(out.String(), w.ID) {
		t.Fatal(out.String(), err)
	}
}

func TestWorkspaceHarnessMetadataAndGrounding(t *testing.T) {
	r, cmd := reclaimRuntime(t, 1)
	root := r.cfg.Roots[0]
	w := workspaceDisk{ID: wsFixtureBranch, Name: "Collaboration branch", Kind: "branch", Path: root, ParentWorkspaceID: wsFixtureParent, OriginPath: filepath.Join(root, "origin"), BaseRef: "main@fixture", BranchName: "ws/feature"}
	var raw map[string]any
	encoded, _ := json.Marshal(w)
	if err := json.Unmarshal(encoded, &raw); err != nil {
		t.Fatal(err)
	}
	raw["activeSessions"] = []map[string]string{{"sessionId": "session-collaborator", "title": "Collaborator"}}
	cmd.Payload["workspace"] = raw
	var profile HarnessConfig
	grounding, err := r.configureWorkspaceProfile(&profile, cmd, root)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(grounding, workspaceGuidance) || !strings.Contains(grounding, w.BaseRef) || profile.runtimeEnv["AIB_WORKSPACE_ORIGIN_WORKSPACE_ID"] != wsFixtureParent || profile.runtimeEnv["AIB_WORKSPACE_BRANCH"] != w.BranchName {
		t.Fatal("workspace lineage is incomplete")
	}
	meta, err := os.ReadFile(profile.runtimeEnv["AIB_WORKSPACE_META_FILE"])
	if err != nil || !bytes.Contains(meta, []byte("session-collaborator")) || !bytes.Contains(meta, []byte(workspaceGuidance)) {
		t.Fatal("invalid workspace metadata", err)
	}
}

func TestWorkspaceGitRewritePreservesInheritedConfig(t *testing.T) {
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "credential.helper")
	t.Setenv("GIT_CONFIG_VALUE_0", "fixture-helper")
	env := map[string]string{}
	if err := gitLoopbackRewrite(env, "https://git.example.test/", "http://localhost:24000/git/", true); err != nil {
		t.Fatal(err)
	}
	if env["GIT_CONFIG_COUNT"] != "3" || env["GIT_CONFIG_KEY_1"] != "url.http://localhost:24000/git/.insteadOf" ||
		env["GIT_CONFIG_VALUE_1"] != "https://git.example.test/" || os.Getenv("GIT_CONFIG_VALUE_0") != "fixture-helper" {
		t.Fatal("Git proxy rewrite did not compose with inherited configuration")
	}
}

func TestArchiveNativeOnlyAndReclaimAfterFailure(t *testing.T) {
	t.Setenv("CODEX_HOME", t.TempDir())
	missing := filepath.Join(t.TempDir(), "missing")
	raw, err := packSessionArchiveMode(t.Context(), missing, "codex", "native-test", "native_only")
	if err != nil || len(raw) >= 1<<20 {
		t.Fatal("native-only archive inspected cwd", err)
	}
	files, _, err := decodeSessionArchive(raw)
	if err != nil || len(files) != 1 {
		t.Fatalf("native-only archive contents %v, %v", files, err)
	}
	r, _ := reclaimRuntime(t, 1)
	rec := addReclaimSession(t, r, "session-example", time.Now())
	rec.persistArchive, rec.cwd, rec.archiveVendor = true, missing, "codex"
	if err := r.execute(Command{Type: "reclaim", SessionID: "session-example", Payload: map[string]any{"allowArchiveFailure": true}}); err != nil {
		t.Fatal(err)
	}
	assertHibernated(t, r, "session-example", rec)
}

func TestArchiveMultiRepoTrackedFilesDoNotHitFileLimit(t *testing.T) {
	t.Setenv("CODEX_HOME", t.TempDir())
	origin := t.TempDir()
	a, b := filepath.Join(origin, "a"), filepath.Join(origin, "b")
	initWorkspaceFixture(t, a)
	initWorkspaceFixture(t, b)
	for i := 0; i < 10001; i++ {
		if err := os.WriteFile(filepath.Join(a, fmt.Sprintf("file-%05d", i)), []byte("fixture\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	commit := reviewArchiveCommit(t, a, "tracked files")
	writeFirstClassWorkspaceFixture(t, filepath.Join(a, "tracked.txt"), "changed\n")
	writeFirstClassWorkspaceFixture(t, filepath.Join(b, "untracked.txt"), "untracked\n")
	writeFirstClassWorkspaceFixture(t, filepath.Join(origin, "notes.txt"), "outside Git\n")
	raw, err := packSessionArchive(context.Background(), origin, "codex", "native-test")
	if err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	if _, err := restoreSessionArchive(t.Context(), raw, dest, "codex", "native-test"); err != nil {
		t.Fatal(err)
	}
	if got := testArchiveGit(t, filepath.Join(dest, "a"), "rev-parse", "HEAD"); got != commit {
		t.Fatal(got)
	}
	requireWorkspaceFile(t, dest, "a/tracked.txt", "changed\n")
	requireWorkspaceFile(t, dest, "a/file-10000", "fixture\n")
	requireWorkspaceFile(t, dest, "b/untracked.txt", "untracked\n")
	requireWorkspaceFile(t, dest, "notes.txt", "outside Git\n")
}

func TestClusterSharedRWOAndExternalClaim(t *testing.T) {
	for _, external := range []bool{false, true} {
		t.Run(fmt.Sprintf("external=%t", external), func(t *testing.T) {
			api := newClusterKubeAPI()
			grant, _ := fakeKubeGrant(t, api.serve)
			spec := RemoteClusterPodSpec{ClusterMachineID: "machine_workspace_test", Namespace: "agents", Image: "worker:fixture", ImagePullPolicy: "IfNotPresent", ControllerURL: "https://controller.example.test", EnrollmentToken: "enroll_synthetic", WorkspaceStorage: "pvc", WorkspaceStorageAccessMode: "rwo", StorageSizeGiB: 20, SharedWorkspace: true}
			claimName := "aib-ws-machine-workspace-test"
			if external {
				claimName = "retained-workspace"
				spec.ExistingPVCName = claimName
				spec.StorageSizeGiB = 0
				claim := corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: claimName}, Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}}}
				api.objects["/api/v1/namespaces/agents/persistentvolumeclaims/"+claimName], _ = json.Marshal(claim)
			}
			for _, worker := range []string{"w-first", "w-second"} {
				spec.WorkerID, spec.PodName = worker, "aib-worker-"+worker
				req := RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_cluster_ensure_pod", ClusterPod: &spec}
				if _, err := runKubernetesClusterOperation(t.Context(), req); err != nil {
					t.Fatal(err)
				}
				var pod corev1.Pod
				api.mu.Lock()
				err := json.Unmarshal(api.objects["/api/v1/namespaces/agents/pods/"+spec.PodName], &pod)
				api.mu.Unlock()
				if err != nil || pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != claimName || pod.Spec.Affinity == nil {
					t.Fatalf("invalid RWO Pod: %+v, %v", pod.Spec, err)
				}
			}
			for _, worker := range []string{"w-first", "w-second"} {
				spec.WorkerID, spec.PodName = worker, "aib-worker-"+worker
				if _, err := runKubernetesClusterOperation(t.Context(), RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_cluster_delete_pod", ClusterPod: &spec}); err != nil {
					t.Fatal(err)
				}
			}
			api.mu.Lock()
			defer api.mu.Unlock()
			var claim corev1.PersistentVolumeClaim
			if err := json.Unmarshal(api.objects["/api/v1/namespaces/agents/persistentvolumeclaims/"+claimName], &claim); err != nil || claim.Spec.AccessModes[0] != corev1.ReadWriteOnce || api.deleted["PersistentVolumeClaim"] != 0 {
				t.Fatal("RWO claim was not preserved", err)
			}
			if external && api.created["PersistentVolumeClaim"] != 0 {
				t.Fatal("external claim was created")
			}
		})
	}
}

func TestWorkspaceDeleteRejectsChangedRepoLayout(t *testing.T) {
	r, w := workspaceFixture(t)
	initWorkspaceFixture(t, filepath.Join(w.OriginPath, "registered"))
	result, err := callWorkspace(t, r, "workspace_derive", w, nil)
	if err != nil {
		t.Fatal(err)
	}
	w = result.(workspaceDisk)
	local := filepath.Join(w.Path, "local")
	initWorkspaceFixture(t, local)
	if _, err := callWorkspace(t, r, "workspace_delete", w, nil); !workspaceErrorIs(err, "WORKSPACE_DIRTY") {
		t.Fatal("accepted extra clean repository", err)
	}
	requireWorkspaceFile(t, local, "tracked.txt", "base\n")
	for _, dir := range []string{"local", "registered"} {
		if err := os.Rename(filepath.Join(w.Path, dir), filepath.Join(r.cfg.Roots[0], dir)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := callWorkspace(t, r, "workspace_delete", w, nil); !workspaceErrorIs(err, "WORKSPACE_DIRTY") {
		t.Fatal("accepted missing repository", err)
	}
	requireWorkspaceFile(t, r.cfg.Roots[0], "registered/tracked.txt", "base\n")
}

func TestWorkspaceDiffTruncatesLargePatch(t *testing.T) {
	r, w := workspaceFixture(t)
	w.Kind, w.OriginPath = "main", ""
	for _, name := range []string{"a", "b"} {
		dir := filepath.Join(w.Path, name)
		initWorkspaceFixture(t, dir)
		writeFirstClassWorkspaceFixture(t, filepath.Join(dir, "tracked.txt"), strings.Repeat("change\n", 90000))
	}
	diff, err := diffWorkspace(t.Context(), w, r.cfg.Roots...)
	if err != nil {
		t.Fatal(err)
	}
	if !diff.Truncated || diff.Clean || len(diff.Repos) != 2 {
		t.Fatalf("truncated=%v clean=%v repos=%d", diff.Truncated, diff.Clean, len(diff.Repos))
	}
	first, second := diff.Repos[0], diff.Repos[1]
	if !strings.HasPrefix(first.Diff, "diff --git") || len(first.Diff) != 384<<10 || second.Diff != "" || second.Stat == "" {
		t.Fatalf("patch lengths %d, %d, second stat %q", len(first.Diff), len(second.Diff), second.Stat)
	}
}

func TestWorkspaceDiffOriginChecks(t *testing.T) {
	r, w := workspaceFixture(t)
	base := initWorkspaceFixture(t, w.Path)
	w.Repos = []workspaceRepo{{RelPath: ".", BaseCommit: base}}
	main := w
	main.Kind, main.OriginPath = "main", ""
	if diff, err := diffWorkspace(t.Context(), main, r.cfg.Roots...); err != nil || !diff.Clean || len(diff.Repos) != 1 {
		t.Fatal(diff, err)
	}
	if _, err := diffWorkspace(t.Context(), w, r.cfg.Roots...); !workspaceErrorIs(err, "ORIGIN_NOT_GIT") {
		t.Fatal("expected non-Git origin error", err)
	}
}

func TestScanWorkspaceReposSkipsSystemDirectories(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"System Volume Information", "$RECYCLE.BIN"} {
		writeFirstClassWorkspaceFixture(t, filepath.Join(root, name, ".git"), "invalid")
	}
	if repos, err := scanWorkspaceRepos(t.Context(), root); err != nil || len(repos) != 0 {
		t.Fatal(repos, err)
	}
}

func TestScanWorkspaceReposPermissionDenied(t *testing.T) {
	root := t.TempDir()
	private := filepath.Join(root, "private")
	if err := os.Mkdir(private, 0); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" {
		// Unix mode bits do not restrict directory listing on Windows.
		if out, err := exec.Command("icacls", private, "/deny", "*S-1-1-0:(RD)").CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
		defer func() {
			if out, err := exec.Command("icacls", private, "/remove:d", "*S-1-1-0").CombinedOutput(); err != nil {
				t.Error(err, string(out))
			}
		}()
	} else {
		defer os.Chmod(private, 0700)
		if _, err := os.ReadDir(private); err == nil {
			t.Skip("process can read mode 000 directories")
		}
	}
	if _, err := scanWorkspaceRepos(t.Context(), private); !errors.Is(err, os.ErrPermission) {
		t.Fatal("unreadable root should fail", err)
	}
	if _, err := scanWorkspaceRepos(t.Context(), root); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceNestedProjectDeriveMergeAndDelete(t *testing.T) {
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(root, "nested-app")
	if err := os.Mkdir(origin, 0700); err != nil {
		t.Fatal(err)
	}
	initWorkspaceFixture(t, origin)
	r := &Runtime{cfg: Config{Roots: []string{root}}}
	w := workspaceDisk{
		ID:                wsFixtureBranch,
		Name:              "Nested Feature",
		Kind:              "branch",
		Path:              filepath.Join(origin, ".aib-workspaces", wsFixtureBranch),
		OriginPath:        origin,
		ParentWorkspaceID: wsFixtureParent,
		BranchName:        "ws/nested-feature",
	}
	forged := w
	forged.Path = filepath.Join(root, "other-app", ".aib-workspaces", wsFixtureBranch)
	if r.managedBranchWorkspacePath(forged) {
		t.Fatalf("forged nested branch path outside OriginPath should be rejected")
	}

	result, err := callWorkspace(t, r, "workspace_derive", w, nil)
	if err != nil {
		t.Fatalf("derive nested branch workspace: %v", err)
	}
	w = result.(workspaceDisk)
	writeFirstClassWorkspaceFixture(t, filepath.Join(w.Path, "tracked.txt"), "nested-change\n")
	commit := reviewArchiveCommit(t, w.Path, "nested feature")
	if _, err := callWorkspace(t, r, "workspace_merge_back", w, nil); err != nil {
		t.Fatalf("merge back nested branch workspace: %v", err)
	}
	if got := testArchiveGit(t, origin, "rev-parse", "HEAD"); got != commit {
		t.Fatalf("origin HEAD = %s, want %s", got, commit)
	}
	if _, err := callWorkspace(t, r, "workspace_delete", w, nil); err != nil {
		t.Fatalf("delete nested branch workspace: %v", err)
	}
}
