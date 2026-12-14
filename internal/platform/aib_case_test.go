package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestAIBCaseCommands(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "asess_"+strings.Repeat("c", 32))
	t.Setenv("AIB_SESSION_ID", "session_demo")
	t.Setenv("AIB_CASE_ID", "case_demo")
	dir := t.TempDir()
	evidence, findings := filepath.Join(dir, "evidence.json"), filepath.Join(dir, "findings.json")
	if err := os.WriteFile(evidence, []byte(`{"test":"passed"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(findings, []byte(`[{"path":"test.go","message":"failure"}]`), 0600); err != nil {
		t.Fatal(err)
	}
	type call struct {
		method, path string
		body         map[string]any
	}
	requests := make(chan call, 5)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && err != io.EOF {
			t.Error(err)
		}
		if r.Method == "POST" && r.Header.Get("Idempotency-Key") == "" {
			t.Error("missing idempotency key")
		}
		requests <- call{r.Method, r.URL.RequestURI(), body}
		_, _ = io.WriteString(w, `{"case":{"id":"case_demo"}}`)
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	run := func(args ...string) call {
		t.Helper()
		var out bytes.Buffer
		if err := RunAIB(context.Background(), append([]string{"case"}, args...), strings.NewReader(""), &out); err != nil {
			t.Fatal(err)
		}
		if !json.Valid(out.Bytes()) {
			t.Fatal(out.String())
		}
		return <-requests
	}
	if c := run("list", "--project", "project_demo", "--status", "ready"); c.path != "/api/v1/runtime/cases?scope=project&scopeId=project_demo&status=ready" || c.method != "GET" {
		t.Fatal(c)
	}
	if c := run("show", "case_demo", "--format", "json"); c.path != "/api/v1/runtime/cases/case_demo" || c.method != "GET" {
		t.Fatal(c)
	}
	c := run("report", "--summary", "Observed failures", "--commit", strings.Repeat("a", 40), "--findings-file", findings)
	if len(c.body) != 3 || len(c.body["findings"].([]any)) != 1 || c.path != "/api/v1/runtime/cases/case_demo/report" {
		t.Fatal(c)
	}
	if c = run("events", "case_demo", "--after-seq", "3"); c.path != "/api/v1/runtime/cases/case_demo/events?afterSeq=3" {
		t.Fatal(c)
	}
	if c = run("child", "case_demo", "--file", evidence); c.path != "/api/v1/runtime/cases/case_demo/children" {
		t.Fatal(c)
	}
	if c = run("delegate", "--project", "p", "--file", evidence); c.path != "/api/v1/runtime/my/case-delegations" || c.body["projectId"] != "p" {
		t.Fatal(c)
	}
	t.Setenv("AIB_CASE_ID", "")
	if c = run("report", "--summary", "Recovered"); c.path != "/api/v1/runtime/cases/current/report" {
		t.Fatal(c)
	}
	if c = run("handoff", "--title", "Follow up", "--objective", "Restore", "--protocol", "custom/v1"); c.body["protocolId"] != "custom/v1" || c.body["sessionId"] != nil {
		t.Fatal(c)
	}
	var out bytes.Buffer
	if err := RunAIB(context.Background(), []string{"case", "list", "--project", "p", "--personal"}, strings.NewReader(""), &out); err == nil {
		t.Fatal("conflicting scopes accepted")
	}
}

func TestCaseRuntimeEnvironment(t *testing.T) {
	r := &Runtime{}
	c := Command{SessionID: "session_demo", Payload: map[string]any{"runtimeEndpoint": "http://localhost:24000", "sessionToken": "asess_" + strings.Repeat("a", 32), "caseId": "case_test"}}
	profile, err := r.runtimeProfile(HarnessConfig{}, c)
	if err != nil || profile.runtimeEnv["AIB_CASE_ID"] != "case_test" {
		t.Fatal(profile.runtimeEnv["AIB_CASE_ID"], err)
	}
	c.Payload["caseId"] = []any{"case_test"}
	if _, err = r.runtimeProfile(HarnessConfig{}, c); err == nil {
		t.Fatal("invalid case context accepted")
	}
}

func TestAIBCaseUsesSavedSessionCredential(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	for _, key := range []string{"AIB_SESSION_TOKEN", "AIB_RUNTIME_RELAY_KEY", "AIB_SESSION_ID", "AIB_RUN_ID", "AIB_SCRIPT_RUN_ID"} {
		t.Setenv(key, "")
	}
	token := "asess_" + strings.Repeat("c", 32)
	paths := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		paths <- r.Method + " " + r.URL.Path
		if !strings.HasPrefix(r.URL.Path, "/api/v1/runtime/") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, `{"case":{"id":"case_saved"}}`)
	}))
	defer server.Close()
	ctx := context.Background()
	if err := RunAIB(ctx, []string{"auth", "login", "--endpoint", server.URL, "--token-stdin"}, strings.NewReader(token), io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"case", "list"},
		{"case", "show", "case_saved"},
		{"case", "handoff", "--title", "Saved runtime", "--protocol", "demo/v1", "--objective", "test"},
	} {
		if err := RunAIB(ctx, args, strings.NewReader(""), io.Discard); err != nil {
			t.Fatal(args, err)
		}
	}
	want := []string{"GET /api/v1/runtime/status", "GET /api/v1/runtime/cases", "GET /api/v1/runtime/cases/case_saved", "POST /api/v1/runtime/cases/handoff"}
	for _, expected := range want {
		if got := <-paths; got != expected {
			t.Fatalf("got %s, want %s", got, expected)
		}
	}
}

func TestAIBCaseShowReadsLargeReportHistory(t *testing.T) {
	t.Setenv("AIB_RUNTIME_RELAY_KEY", "")
	t.Setenv("AIB_SESSION_TOKEN", "asess_"+strings.Repeat("c", 32))
	evidence := strings.Repeat("x", 220<<10)
	type savedReport struct {
		Evidence map[string]string `json:"evidence"`
	}
	type reportPayload struct {
		Report savedReport `json:"report"`
	}
	type timelineEvent struct {
		Payload reportPayload `json:"payload"`
	}
	report := savedReport{Evidence: map[string]string{"log": evidence}}
	entry := timelineEvent{Payload: reportPayload{Report: report}}
	timeline := []timelineEvent{entry, entry, entry, entry}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"case": map[string]any{"latestReport": report}, "timeline": timeline})
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	var out bytes.Buffer
	if err := RunAIB(context.Background(), []string{"case", "show", "case_large"}, strings.NewReader(""), &out); err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Case struct {
			LatestReport savedReport `json:"latestReport"`
		} `json:"case"`
		Timeline []timelineEvent `json:"timeline"`
	}
	if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.Case.LatestReport.Evidence["log"] != evidence || !reflect.DeepEqual(parsed.Timeline, timeline) {
		t.Fatal("case show did not return the full response")
	}
	if err := RunAIB(context.Background(), []string{"case", "list"}, strings.NewReader(""), io.Discard); err == nil || !strings.Contains(err.Error(), "1 MiB") {
		t.Fatalf("ordinary response limit changed: %v", err)
	}
}

func TestCaseProtocolsAndTreeHandoff(t *testing.T) {
	token := "asess_" + strings.Repeat("x", 32)
	t.Setenv("AIB_SESSION_TOKEN", token)
	t.Setenv("AIB_RUNTIME_RELAY_KEY", "")
	const protocols = `{"protocols":[{"id":"tree/v1","autonomy":"full","requiresCode":true,"supportsPreplannedChildren":true,"entry":"plan","nodes":["plan","verify"]}]}`
	const tree = `{"protocolId":"tree/v1","title":"old","objective":"ship","children":[{"key":"a","title":"A","objective":"first","protocolId":"task"},{"key":"b","title":"B","objective":"second","protocolId":"tree/v1","dependsOn":["a"],"children":[{"key":"c","title":"C","objective":"test","protocolId":"task"}]}]}`
	file := filepath.Join(t.TempDir(), "plan.json")
	if err := os.WriteFile(file, []byte(tree), 0600); err != nil {
		t.Fatal(err)
	}
	var want map[string]any
	if err := json.Unmarshal([]byte(tree), &want); err != nil {
		t.Fatal(err)
	}
	want["title"], want["workspaceId"] = "new", "ws"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("missing session token")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/runtime/cases/protocols":
			io.WriteString(w, protocols)
		case "POST /api/v1/runtime/cases/handoff":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if reflect.DeepEqual(body, want) {
				w.WriteHeader(201)
				io.WriteString(w, `{"case":{"id":"case_created"}}`)
			} else {
				if body["title"] != "old" || body["children"] == nil {
					t.Error(body)
				}
				w.WriteHeader(202)
				io.WriteString(w, `{"mode":"proposal_pending","proposalId":"p1"}`)
			}
		default:
			t.Error(r.URL)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	run := func(args ...string) string {
		t.Helper()
		var out bytes.Buffer
		if err := RunAIB(t.Context(), append([]string{"case"}, args...), nil, &out); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	got := run("protocols", "--format", "text")
	for _, field := range []string{"tree/v1", "autonomy", "full", "requiresCode=true", "supportsPreplannedChildren=true", "entry", "plan", "nodes", "verify"} {
		if !strings.Contains(got, field) {
			t.Fatal(got)
		}
	}
	if got := run("protocols", "--format", "json"); !json.Valid([]byte(got)) || !strings.Contains(got, "tree/v1") {
		t.Fatal(got)
	}
	if got := run("handoff", "--file", file, "--title", "new", "--workspace", "ws"); !strings.Contains(got, "case_created") {
		t.Fatal(got)
	}
	if got := run("handoff", "--file", file, "--format", "json"); !json.Valid([]byte(got)) || !strings.Contains(got, "proposal_pending") || !strings.Contains(got, "click Confirm") || !strings.Contains(got, "p1") {
		t.Fatal(got)
	}
}

func TestAIBCaseMergeBack(t *testing.T) {
	token := "asess_" + strings.Repeat("m", 32)
	t.Setenv("AIB_SESSION_TOKEN", token)
	t.Setenv("AIB_RUNTIME_RELAY_KEY", "")

	var gotMethod, gotPath string
	var gotBody map[string]any
	var respStatus int
	var respBody string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.RequestURI()
		gotBody = nil
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil && err != io.EOF {
			t.Error(err)
		}
		if r.Header.Get("Idempotency-Key") == "" {
			t.Error("missing Idempotency-Key")
		}
		w.WriteHeader(respStatus)
		_, _ = io.WriteString(w, respBody)
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)

	// 1. Default text output on 200.
	respStatus = http.StatusOK
	respBody = `{"merged":true,"alreadyMerged":false,"workspaceId":"ws_1","caseId":"case_mb","branch":"aib/case-case_mb","targetBranch":"main","beforeHead":"` + strings.Repeat("1", 40) + `","headCommit":"` + strings.Repeat("2", 40) + `","candidateCommit":"` + strings.Repeat("2", 40) + `","strategy":"ff"}`
	var out bytes.Buffer
	if err := RunAIB(context.Background(), []string{"case", "merge-back", "case_mb"}, strings.NewReader(""), &out); err != nil {
		t.Fatal(err)
	}
	if gotMethod != "POST" || gotPath != "/api/v1/runtime/cases/case_mb/merge-back" || len(gotBody) != 0 {
		t.Fatalf("unexpected request: %s %s %#v", gotMethod, gotPath, gotBody)
	}
	for _, want := range []string{"merged=true", "alreadyMerged=false", "targetBranch=main", "headCommit=" + strings.Repeat("2", 40), "strategy=ff"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("text output %q missing %q", out.String(), want)
		}
	}

	// 2. --strategy merge --format json.
	out.Reset()
	if err := RunAIB(context.Background(), []string{"case", "merge-back", "case_mb", "--strategy", "merge", "--format", "json"}, strings.NewReader(""), &out); err != nil {
		t.Fatal(err)
	}
	if gotBody["strategy"] != "merge" {
		t.Fatalf("expected strategy=merge, got %#v", gotBody)
	}
	if !json.Valid(out.Bytes()) || !strings.Contains(out.String(), `"targetBranch": "main"`) {
		t.Fatalf("expected formatted JSON, got %q", out.String())
	}

	// 3. MERGE_CONFLICT error with conflictFiles in error.details.
	respStatus = http.StatusConflict
	respBody = `{"error":{"code":"MERGE_CONFLICT","message":"合回目标工作区时发生代码冲突","details":{"conflictFiles":["a.go","b.go"]}}}`
	err := RunAIB(context.Background(), []string{"case", "merge-back", "case_mb"}, strings.NewReader(""), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "MERGE_CONFLICT") || !strings.Contains(err.Error(), "a.go, b.go") {
		t.Fatalf("expected MERGE_CONFLICT error with conflictFiles, got %v", err)
	}

	// 4. MERGE_CONFLICT error with direct error.conflictFiles.
	respBody = `{"error":{"code":"MERGE_CONFLICT","message":"conflict","conflictFiles":["x.go","y.go"]}}`
	err = RunAIB(context.Background(), []string{"case", "merge-back", "case_mb"}, strings.NewReader(""), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "x.go, y.go") {
		t.Fatalf("expected direct conflictFiles in error, got %v", err)
	}

	// 5. Invalid flags / caseId.
	for _, badArgs := range [][]string{
		{"case", "merge-back"},
		{"case", "merge-back", "not_a_case"},
		{"case", "merge-back", "case_mb", "--strategy", "squash"},
		{"case", "merge-back", "case_mb", "--format", "compact"},
	} {
		if err := RunAIB(context.Background(), badArgs, strings.NewReader(""), io.Discard); err == nil {
			t.Fatalf("expected error for %v", badArgs)
		}
	}
}
