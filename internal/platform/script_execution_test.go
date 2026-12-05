package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func scriptNodeFixture(t *testing.T, root string, launch *scriptLaunch, routes ...func(http.ResponseWriter, *http.Request) bool) (*Runtime, Command) {
	t.Helper()
	r := m3Runtime(t, root)
	const nodeID = "node_script_fixture"
	const nodeToken = "local-fixture-node-token"
	if err := r.store.Enroll(nodeID, nodeToken); err != nil {
		t.Fatal(err)
	}
	launch.RunID = "srun_node_fixture"
	launch.SessionToken = "asrun_" + launch.RunID + ".fixture"
	launch.Deadline = time.Now().Add(40 * time.Second)
	if launch.TimeoutSeconds == 0 {
		launch.TimeoutSeconds = 40
	}
	launch.HopCount = 2
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/v1/machines/"+nodeID+"/script-runs/"+launch.RunID+"/payload" {
			if req.Header.Get("Authorization") != "Bearer "+nodeToken {
				t.Error("script payload did not use Node credentials")
			}
			_ = json.NewEncoder(w).Encode(launch)
			return
		}
		for _, route := range routes {
			if route(w, req) {
				return
			}
		}
		http.NotFound(w, req)
	}))
	t.Cleanup(server.Close)
	launch.RuntimeEndpoint = server.URL
	r.client = NewClient(server.URL, r.store)
	return r, Command{ID: launch.RunID + "_start", MachineID: nodeID, Type: "script_start", Payload: map[string]any{"runId": launch.RunID}, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}
}

func scriptNodeEvents(t *testing.T, r *Runtime) []scriptRunEvent {
	t.Helper()
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	out := []scriptRunEvent{}
	for _, item := range r.store.data.Outbox {
		if !strings.HasSuffix(item.Path, "/events") {
			continue
		}
		var e scriptRunEvent
		if err := json.Unmarshal(item.Body, &e); err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

func waitScriptNode(t *testing.T, r *Runtime, ready func([]scriptRunEvent) bool) []scriptRunEvent {
	t.Helper()
	limit := time.Now().Add(16 * time.Second)
	for time.Now().Before(limit) {
		events := scriptNodeEvents(t, r)
		if ready(events) {
			return events
		}
		select {
		case err := <-r.fatal:
			t.Fatal(err)
		default:
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("script did not reach the expected lifecycle event")
	return nil
}

func scriptTerminalEvent(events []scriptRunEvent) bool {
	return len(events) > 0 && events[len(events)-1].Type == "finished"
}

func scriptOutput(events []scriptRunEvent, stream string) string {
	var output strings.Builder
	for _, event := range events {
		if event.Type == "log" && event.Stream == stream {
			output.WriteString(event.Chunk)
		}
	}
	return output.String()
}

func TestScriptNodeInlineRedactionAndInput(t *testing.T) {
	if _, _, _, err := scriptInterpreter("python"); err != nil {
		t.Skip("Python fixture interpreter unavailable")
	}
	t.Setenv("AI_BUILDER_ENROLLMENT_TOKEN", "host-fixture-secret")
	const secret = "fixture-very-private-deploy"
	launch := scriptLaunch{Runtime: "python", ExecMode: "inline", ProjectID: "project_fixture", Env: map[string]string{"DEPLOY_KEY": secret}, Secrets: []string{secret}, Input: json.RawMessage(`{"order":7}`), Code: `import os, sys, json, time
value = json.load(sys.stdin)
with open(os.environ["AIB_EVENT_FILE"], "r", encoding="utf-8") as f:
    assert json.load(f) == value
assert value["order"] == 7
assert os.environ["AIB_PROJECT_ID"] == "project_fixture"
assert os.environ["AIB_EVENT_HOP"] == "2"
assert os.environ["AIB_RUN_ID"] == "srun_node_fixture"
assert "AI_BUILDER_ENROLLMENT_TOKEN" not in os.environ
for stream in (sys.stdout, sys.stderr):
    secret = os.environ["DEPLOY_KEY"]
    stream.write(secret[:8])
    stream.flush()
    time.sleep(0.22)
    stream.write(secret[8:] + "\n")
    stream.flush()
print(os.environ["AIB_SESSION_TOKEN"])
print("input-ok")
`}
	r, c := scriptNodeFixture(t, t.TempDir(), &launch)
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	events := waitScriptNode(t, r, scriptTerminalEvent)
	last := events[len(events)-1]
	if last.Status != "succeeded" || last.ExitCode == nil || *last.ExitCode != 0 {
		t.Fatal(last)
	}
	out, stderr := scriptOutput(events, "stdout"), strings.ReplaceAll(scriptOutput(events, "stderr"), "\r\n", "\n")
	if strings.Contains(out+stderr, secret) || strings.Contains(out+stderr, secret[:8]) ||
		strings.Contains(out, launch.SessionToken) || strings.Count(out, "[redacted]") != 2 ||
		stderr != "[redacted]\n" || !strings.Contains(out, "input-ok") {
		t.Fatal(out, stderr)
	}
	for i, event := range events {
		if event.Seq != i+1 || event.InstanceID != r.instance {
			t.Fatal(event)
		}
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(r.store.path), ".script-runs", launch.RunID)); !os.IsNotExist(err) {
		t.Fatal("temporary inline state remained after exit")
	}
}

func TestScriptNodeEmitsFollowupEvent(t *testing.T) {
	if _, _, _, err := scriptInterpreter("python"); err != nil {
		t.Skip("Python fixture interpreter unavailable")
	}
	launch := scriptLaunch{Runtime: "python", ExecMode: "inline", ProjectID: "project_fixture",
		Input: json.RawMessage(`{"id":"evt_start","payload":{"order":7}}`),
		Code: `import json, os, sys, urllib.request
event = json.load(sys.stdin)
assert os.environ["AIB_EVENT_HOP"] == "2"
body = {"summary": "completed", "payload": event["payload"], "dedupKey": event["id"]}
request = urllib.request.Request(os.environ["AIB_RUNTIME_ENDPOINT"] + "/api/v1/event-sources/evsrc_followup/emit",
    json.dumps(body).encode(), {"Content-Type": "application/json", "Authorization": "Bearer " + os.environ["AIB_SESSION_TOKEN"]})
with urllib.request.urlopen(request, timeout=8) as result:
    assert result.status == 201
    print(json.load(result)["event"]["id"])
`}
	r, c := scriptNodeFixture(t, t.TempDir(), &launch, func(w http.ResponseWriter, req *http.Request) bool {
		if req.URL.Path != "/api/v1/event-sources/evsrc_followup/emit" {
			return false
		}
		var body struct {
			Summary  string
			DedupKey string
			Payload  struct{ Order int }
		}
		if req.Method != "POST" || req.Header.Get("Authorization") != "Bearer "+launch.SessionToken ||
			json.NewDecoder(req.Body).Decode(&body) != nil || body.Summary != "completed" || body.DedupKey != "evt_start" || body.Payload.Order != 7 {
			t.Error("invalid follow-up event from script runtime")
			w.WriteHeader(400)
			return true
		}
		w.WriteHeader(201)
		_, _ = io.WriteString(w, `{"event":{"id":"evt_followup","hopCount":3}}`)
		return true
	})
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	events := waitScriptNode(t, r, scriptTerminalEvent)
	if last := events[len(events)-1]; last.Status != "succeeded" || !strings.Contains(scriptOutput(events, "stdout"), "evt_followup") {
		t.Fatal(last, scriptOutput(events, "stderr"))
	}
}

func commitScriptFixture(t *testing.T, root string) (string, string) {
	t.Helper()
	dir := filepath.Join(root, "source")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	git := func(input string, args ...string) string {
		t.Helper()
		result, err := runGit(context.Background(), dir, nil, strings.NewReader(input), args...)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(result)
	}
	git("", "init", "--bare")
	blob := git("checked-out-content\n", "hash-object", "-w", "--stdin")
	tree := git("100644 blob "+blob+"\tfixture.txt\n", "mktree")
	commit := git("initial fixture\n", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit-tree", tree)
	git("", "update-ref", "refs/heads/main", commit)
	git("", "symbolic-ref", "HEAD", "refs/heads/main")
	return dir, commit
}

func TestScriptNodeManagedAndAttachedRepo(t *testing.T) {
	if _, _, _, err := scriptInterpreter("python"); err != nil {
		t.Skip("Python fixture interpreter unavailable")
	}
	root := t.TempDir()
	source, commit := commitScriptFixture(t, root)
	for _, mode := range []string{"managed", "attached"} {
		t.Run(mode, func(t *testing.T) {
			cwd := filepath.Join(root, mode)
			if mode == "attached" {
				if _, err := runGit(context.Background(), root, nil, nil, "clone", "--branch", "main", "--", source, cwd); err != nil {
					t.Fatal(err)
				}
			}
			launch := scriptLaunch{Runtime: "python", ExecMode: "repo", LocationMode: mode, Cwd: cwd, Branch: "main",
				RepoManifest: &repoManifest{PrimaryRemoteURL: source, DefaultBranch: "main"},
				Code:         "from pathlib import Path\nprint(Path('fixture.txt').read_text().strip())\n"}
			r, c := scriptNodeFixture(t, root, &launch)
			if err := r.dispatch(c); err != nil {
				t.Fatal(err)
			}
			events := waitScriptNode(t, r, scriptTerminalEvent)
			last := events[len(events)-1]
			if last.Status != "succeeded" || last.CommitSHA != commit || !strings.Contains(scriptOutput(events, "stdout"), "checked-out-content") {
				t.Fatal(events)
			}
			if mode == "managed" {
				if _, err := os.Stat(filepath.Join(cwd, "worktrees", launch.RunID)); !os.IsNotExist(err) {
					t.Fatal("CI worktree was retained", err)
				}
			} else if _, err := os.Stat(filepath.Join(cwd, "fixture.txt")); err != nil {
				t.Fatal("attached checkout was modified", err)
			}
		})
	}
}

func TestScriptNodeCancelWaitsForOwnedDescendants(t *testing.T) {
	if _, _, _, err := scriptInterpreter("python"); err != nil {
		t.Skip("Python fixture interpreter unavailable")
	}
	root := t.TempDir()
	marker := filepath.Join(root, "unexpected-descendant")
	launch := scriptLaunch{Runtime: "python", ExecMode: "inline", Env: map[string]string{"SCRIPT_MARKER": marker}, Code: `import os, subprocess, sys, time
subprocess.Popen([sys.executable, "-c", "import time, pathlib, sys; time.sleep(2); pathlib.Path(sys.argv[1]).write_text('alive')", os.environ["SCRIPT_MARKER"]])
print("child-started", flush=True)
time.sleep(30)
`}
	r, c := scriptNodeFixture(t, root, &launch)
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	waitScriptNode(t, r, func(events []scriptRunEvent) bool {
		return strings.Contains(scriptOutput(events, "stdout"), "child-started")
	})
	cancel := c
	cancel.Type, cancel.ID = "script_cancel", launch.RunID+"_cancel"
	if err := r.dispatch(cancel); err != nil {
		t.Fatal(err)
	}
	events := waitScriptNode(t, r, scriptTerminalEvent)
	if last := events[len(events)-1]; last.Status != "canceled" {
		t.Fatal(last)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(r.store.path), ".script-runs", launch.RunID)); !os.IsNotExist(err) {
		t.Fatal("temporary directory was not removed before reporting exit")
	}
	time.Sleep(2200 * time.Millisecond)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("a canceled descendant kept running")
	}
}

func TestScriptNodeTimeoutReportsAfterExit(t *testing.T) {
	if _, _, _, err := scriptInterpreter("python"); err != nil {
		t.Skip("Python fixture interpreter unavailable")
	}
	launch := scriptLaunch{Runtime: "python", ExecMode: "inline", Code: "import time\ntime.sleep(30)\n"}
	r, c := scriptNodeFixture(t, t.TempDir(), &launch)
	launch.Deadline = time.Now().Add(800 * time.Millisecond)
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	events := waitScriptNode(t, r, scriptTerminalEvent)
	if last := events[len(events)-1]; last.Status != "timed_out" {
		t.Fatal(last)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(r.store.path), ".script-runs", launch.RunID)); !os.IsNotExist(err) {
		t.Fatal("timeout was reported before temporary state was cleared")
	}
}
func TestScriptStreamingRedactionAndTruncationBoundaries(t *testing.T) {
	var output bytes.Buffer
	r := newScriptRedactor([]string{"abcdefghij", "abc"}, func(p []byte) { _, _ = output.Write(p) })
	for _, p := range []string{"Xabc", "de", "fgh", "ijY", "abc", "!"} {
		_, _ = io.WriteString(r, p)
	}
	r.drain(true)
	if out := output.String(); out != "X[redacted]Y[redacted]!" {
		t.Fatal(out)
	}
	rec := &scriptReporter{}
	rec.appendLog("stdout", bytes.Repeat([]byte("x"), scriptLogLimit))
	rec.appendLog("stderr", []byte("ignored"))
	bytesStored := 0
	var trailers int
	for _, chunk := range rec.logs {
		bytesStored += len(chunk.Chunk)
		if chunk.Stream == "system" && chunk.Chunk == scriptLogTrailer {
			trailers++
		}
	}
	if bytesStored != scriptLogLimit || trailers != 1 {
		t.Fatal(bytesStored, trailers)
	}
}

func TestAIBScriptCommandsAndNoRuntimeCredentialFallback(t *testing.T) {
	var requests []string
	httpCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls++
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		if r.Header.Get("Authorization") != "Bearer asrun_srun_fixture.valid" {
			w.WriteHeader(401)
			fmt.Fprint(w, `{"error":{"code":"UNAUTHORIZED","message":"Script runtime token expired"}}`)
			return
		}
		if r.URL.Path == "/api/v1/scripts/scr_fixture/run" {
			if r.Header.Get("X-AIBuilder-Client") != "cli" {
				t.Error("CLI provenance missing")
			}
			fmt.Fprint(w, `{"run":{"id":"srun_fixture","status":"queued"}}`)
		} else if strings.HasSuffix(r.URL.Path, "/logs") {
			if r.URL.Query().Get("afterSeq") == "0" {
				fmt.Fprint(w, `{"run":{"id":"srun_fixture","status":"succeeded"},"chunks":[{"chunk":"done\n","stream":"stdout"}],"nextSeq":2}`)
			} else {
				fmt.Fprint(w, `{"run":{"status":"succeeded"},"chunks":[],"nextSeq":2}`)
			}
		} else {
			fmt.Fprint(w, `{"run":{"id":"srun_fixture","status":"succeeded"}}`)
		}
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	t.Setenv("AIB_SESSION_TOKEN", "asrun_srun_fixture.valid")
	for _, args := range [][]string{
		{"list", "--personal"}, {"save", "--name", "Fixture", "--runtime", "python", "--code-file", "-"}, {"show", "scr_fixture"},
		{"run", "scr_fixture", "--wait"}, {"status", "srun_fixture"}, {"logs", "srun_fixture", "--follow"}, {"cancel", "srun_fixture"},
	} {
		var out bytes.Buffer
		if err := RunAIB(context.Background(), append([]string{"script"}, args...), strings.NewReader("print('fixture')"), &out); err != nil {
			t.Fatal(args, err)
		}
		if args[0] == "logs" && out.String() != "done\n" {
			t.Fatal(out.String())
		}
	}
	t.Setenv("AIB_SESSION_TOKEN", "asrun_srun_fixture.expired")
	var out bytes.Buffer
	err := RunAIB(context.Background(), []string{"script", "list", "--personal"}, strings.NewReader(""), &out)
	if err == nil || !strings.Contains(err.Error(), "Script runtime token expired") || out.Len() != 0 {
		t.Fatal(err, out.String())
	}
	t.Setenv("AIB_SESSION_TOKEN", "")
	t.Setenv("AIB_RUN_ID", "srun_fixture")
	if err = RunAIB(context.Background(), []string{"script", "list", "--personal"}, strings.NewReader(""), io.Discard); err == nil || !strings.Contains(err.Error(), "injected") {
		t.Fatal(err)
	}
	server.Close()
	if httpCalls != 10 || len(requests) != 10 {
		t.Fatal(requests)
	}
}

func TestScriptNodeTimeoutUpperBound(t *testing.T) {
	if _, _, _, err := scriptInterpreter("python"); err != nil {
		t.Skip("Python fixture interpreter unavailable")
	}
	for _, seconds := range []int{86400, 86401} {
		t.Run(fmt.Sprint(seconds), func(t *testing.T) {
			launch := scriptLaunch{Runtime: "python", ExecMode: "inline", Code: "print('completed')", TimeoutSeconds: seconds}
			r, c := scriptNodeFixture(t, t.TempDir(), &launch)
			if err := r.dispatch(c); err != nil {
				t.Fatal(err)
			}
			events := waitScriptNode(t, r, scriptTerminalEvent)
			last := events[len(events)-1]
			if seconds == 86400 && last.Status != "succeeded" || seconds == 86401 && (last.Status != "failed" || !strings.Contains(last.ErrorMessage, "invalid script launch metadata")) {
				t.Fatal(last)
			}
		})
	}
}
