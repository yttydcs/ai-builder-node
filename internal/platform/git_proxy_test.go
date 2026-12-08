package platform

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type gitHarnessReceipt struct {
	Output string
	OK     bool
	Leaked bool
}

func TestWorkspaceGitProxyHarnessPeer(t *testing.T) {
	index := -1
	for i, arg := range os.Args {
		if arg == "aib-git-harness-peer" {
			index = i
			break
		}
	}
	if index < 0 {
		return
	}
	receipt := gitHarnessReceipt{}
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "AIB_SESSION_TOKEN=") || strings.HasPrefix(entry, "AIB_GIT_SECRET=") ||
			strings.Contains(entry, "synthetic-git-upstream-test-credential") {
			receipt.Leaked = true
		}
	}
	cmd := exec.Command("git", os.Args[index+1:]...)
	out, err := cmd.CombinedOutput()
	receipt.Output, receipt.OK = string(out), err == nil
	_ = json.NewEncoder(os.Stdout).Encode(receipt)
	os.Exit(0)
}

func workspaceGitHarnessCommand(t *testing.T, endpoint, token, cwd string, args ...string) gitHarnessReceipt {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	runtime := &Runtime{}
	profile, err := runtime.runtimeProfile(HarnessConfig{ID: "git-fixture", Command: executable,
		Args: append([]string{"-test.run=^TestWorkspaceGitProxyHarnessPeer$", "--", "aib-git-harness-peer"}, args...)},
		Command{SessionID: "session_git_fixture", Payload: map[string]any{"runtimeEndpoint": endpoint, "sessionToken": token, "gitProxyHosts": []string{"git.example.test"}}})
	if err != nil {
		t.Fatal(err)
	}
	responses := make(chan map[string]any, 1)
	wire, err := StartWire(profile, cwd, func(m map[string]any) { responses <- m }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	select {
	case envelope := <-responses:
		var receipt gitHarnessReceipt
		if err := decodeGitValue(envelope, &receipt); err != nil {
			t.Fatal(err)
		}
		return receipt
	case <-time.After(15 * time.Second):
		t.Fatal("Git fixture Harness did not return a result")
		return gitHarnessReceipt{}
	}
}

// The Controller integration fixture can run the same native-Git Harness
// through the real Node Wire by pointing AIB_GIT_RELAY_TEST_BINARY at go test -c.
func TestWorkspaceGitProxyExternalPeer(t *testing.T) {
	separator := -1
	for i, arg := range os.Args {
		if arg == "aib-git-external-peer" {
			separator = i
			break
		}
	}
	if separator < 0 {
		return
	}
	var input struct{ Endpoint, Token string }
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		t.Fatal(err)
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	receipt := workspaceGitHarnessCommand(t, input.Endpoint, input.Token, cwd, os.Args[separator+1:]...)
	_ = json.NewEncoder(os.Stdout).Encode(receipt)
	os.Exit(0)
}

func workspaceGitBackend(t *testing.T, root string) (string, http.Handler) {
	t.Helper()
	git, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	seed := t.TempDir()
	m3Repo(t, seed)
	bare := filepath.Join(root, "repo.git")
	testArchiveGit(t, seed, "clone", "--bare", "--", seed, bare)
	testArchiveGit(t, bare, "config", "http.receivepack", "true")
	return bare, &cgi.Handler{Path: git, Args: []string{"http-backend"}, Env: []string{
		"GIT_PROJECT_ROOT=" + filepath.ToSlash(root), "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture",
	}}
}

func TestWorkspaceGitProxyNativeHarnessAndBootstrap(t *testing.T) {
	m3Home(t)
	t.Setenv("AIB_GIT_SECRET", "synthetic-git-upstream-test-credential")
	// gitEnvironment strips ambient bootstrap credentials, and StartWire
	// separately strips all inherited AIB variables before launching a child.
	t.Setenv("AIB_SESSION_TOKEN", "asess_fixture-inherited")
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	bare, backend := workspaceGitBackend(t, t.TempDir())
	original := strings.TrimSpace(testArchiveGit(t, bare, "rev-parse", "HEAD"))
	const remote = "https://git.example.test/repo.git"
	const secret = "synthetic-git-upstream-test-credential"
	const nodeToken = "node_fixture_bootstrap_credential"
	sessionToken := "asess_" + strings.Repeat("a", 32)
	var reads, denied, unexpected atomic.Int32
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || user != "fixture" || password != secret {
			unexpected.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		reads.Add(1)
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(upstream.Close)
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		bootstrap := "/api/v1/node/git-proxy/node_fixture/command_fixture/git.example.test"
		session := "/api/v1/runtime/git-proxy/git.example.test"
		suffix, isBootstrap := strings.CutPrefix(r.URL.Path, bootstrap)
		if !isBootstrap {
			var ok bool
			suffix, ok = strings.CutPrefix(r.URL.Path, session)
			if !ok || auth != "Bearer "+sessionToken {
				unexpected.Add(1)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		} else if auth != "Bearer "+nodeToken {
			unexpected.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if strings.Contains(r.URL.RequestURI(), "git-receive-pack") {
			denied.Add(1)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, upstream.URL+suffix, r.Body)
		if err != nil {
			unexpected.Add(1)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		req.URL.RawQuery = r.URL.RawQuery
		req.ContentLength = r.ContentLength
		req.Header = r.Header.Clone()
		req.SetBasicAuth("fixture", secret)
		res, err := upstream.Client().Do(req)
		if err != nil {
			unexpected.Add(1)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer res.Body.Close()
		w.Header().Set("Content-Type", res.Header.Get("Content-Type"))
		w.WriteHeader(res.StatusCode)
		_, _ = io.Copy(w, res.Body)
	}))
	t.Cleanup(controller.Close)

	store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), controller.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Enroll("node_fixture", nodeToken); err != nil {
		t.Fatal(err)
	}
	rt := &Runtime{cfg: Config{ControllerURL: controller.URL, Roots: []string{root}}, store: store, client: NewClient(controller.URL, store)}
	command := Command{ID: "command_fixture", Type: "workspace_prepare", Payload: map[string]any{
		"repoManifest":      repoManifest{PrimaryRemoteURL: remote, DefaultBranch: "main"},
		"gitBootstrapProxy": true,
		"createDirectory":   true,
		"workspace":         workspaceDisk{ID: "ws_" + strings.Repeat("a", 32), Name: "Fixture", Kind: "main", Path: filepath.Join(root, "prepared")},
	}}
	pool, err := rt.bootstrapGitAuth(command, gitCredentialSet{})
	if err != nil {
		t.Fatal(err)
	}
	env, err := pool.envFor(remote)
	if err != nil {
		t.Fatal(err)
	}
	if combined := strings.Join(env, "\n"); strings.Contains(combined, secret) || strings.Contains(combined, nodeToken) ||
		strings.Contains(combined, "AIB_GIT_SECRET=") || strings.Contains(combined, "AIB_SESSION_TOKEN=") {
		t.Fatal("Git bootstrap child environment contains credentials")
	}
	pool.close()
	trace := filepath.Join(root, "bootstrap-trace.json")
	gitConfig := filepath.Join(os.Getenv("HOME"), ".gitconfig")
	testArchiveGit(t, root, "config", "--file", gitConfig, "trace2.eventTarget", filepath.ToSlash(trace))
	testArchiveGit(t, root, "config", "--file", gitConfig, "trace2.envVars", "GIT_TERMINAL_PROMPT,AIB_GIT_SECRET,AIB_SESSION_TOKEN")
	workspace, err := rt.workspaceOperation(t.Context(), command)
	if err != nil {
		t.Fatal(err)
	}
	prepared := workspace.(workspaceDisk)
	if !prepared.HasGit || len(prepared.Repos) != 1 || prepared.Repos[0].RemoteURL != remote {
		t.Fatal("workspace bootstrap did not check out the canonical manifest repository")
	}
	traceData, err := os.ReadFile(trace)
	if err != nil || !bytes.Contains(traceData, []byte("GIT_TERMINAL_PROMPT")) ||
		bytes.Contains(traceData, []byte(secret)) || bytes.Contains(traceData, []byte(nodeToken)) || bytes.Contains(traceData, []byte("asess_fixture-inherited")) {
		t.Fatal("real Git bootstrap process trace is missing or exposes a credential")
	}

	checkout := filepath.Join(root, "session")
	for _, args := range [][]string{{"clone", "--", remote, checkout}, {"-C", checkout, "fetch", "origin"}, {"-C", checkout, "ls-remote", "origin"}} {
		receipt := workspaceGitHarnessCommand(t, controller.URL, sessionToken, root, args...)
		if !receipt.OK || receipt.Leaked || strings.Contains(receipt.Output, secret) {
			t.Fatalf("Git proxy read failed or leaked credentials: %+v", receipt)
		}
	}
	if !testing.Short() {
		receipt := workspaceGitHarnessCommand(t, controller.URL, sessionToken, checkout, "push", "origin", "HEAD:refs/heads/ws/denied")
		if receipt.OK || receipt.Leaked || !strings.Contains(receipt.Output, "403") || denied.Load() != 1 {
			t.Fatalf("native Git did not get the Controller's 403: %+v", receipt)
		}
	}
	if unexpected.Load() != 0 || reads.Load() < 4 {
		t.Fatal("unexpected Git proxy route or missing authenticated reads")
	}
	refs := testArchiveGit(t, bare, "show-ref")
	if strings.Contains(refs, "ws/denied") || strings.TrimSpace(testArchiveGit(t, bare, "rev-parse", "HEAD")) != original {
		t.Fatal("denied push changed the real upstream Git repository")
	}
	for _, repo := range []string{prepared.Path, checkout} {
		content, err := os.ReadFile(filepath.Join(repo, ".git", "config"))
		if err != nil || bytes.Contains(content, []byte(sessionToken)) || bytes.Contains(content, []byte(nodeToken)) || bytes.Contains(content, []byte(secret)) {
			t.Fatal("a credential was written to Git configuration")
		}
	}
}
