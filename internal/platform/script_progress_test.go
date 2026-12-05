package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestScriptProgressStdoutParsingAndRedaction(t *testing.T) {
	var log bytes.Buffer
	var reports []string
	const secret = "private-key-value"
	lines := scriptProgressLines{
		log: func(raw []byte) { _, _ = log.Write(raw) }, secrets: []string{secret},
		report: func(raw json.RawMessage) { reports = append(reports, string(raw)) },
	}
	redactor := newScriptRedactor(lines.secrets, lines.write)
	for _, chunk := range []string{
		"ordinary\r\n::aib:pro", `gress {"step":"fetch","detail":"private-ke`, `y-value"}` + "\r\n",
		"::aib:progress []\n::aib:progress null\n::aib:progress {Not JSON}\n",
		"::aib:progress " + strings.Repeat("x", scriptProgressLineLimit) + "\n",
		`::aib:progress {"detail":"private\u002dkey-value","percent":0}`,
	} {
		_, _ = redactor.Write([]byte(chunk))
	}
	if len(reports) != 1 || reports[0] != `{"detail":"[redacted]","step":"fetch"}` {
		t.Fatal("complete progress line was not delivered during the stream", reports)
	}
	redactor.drain(true)
	lines.finish()
	if len(reports) != 2 || reports[1] != `{"detail":"[redacted]","percent":0}` {
		t.Fatal(reports)
	}
	if strings.Contains(log.String(), secret) || strings.Contains(log.String(), `private\u002dkey-value`) ||
		!strings.Contains(log.String(), "ordinary\r\n") || !strings.Contains(log.String(), "::aib:progress {Not JSON}\n") {
		t.Fatal("stdout logs lost normal text or retained a progress secret")
	}
}

func TestScriptProgressNodeRunOutbox(t *testing.T) {
	if _, _, _, err := scriptInterpreter("python"); err != nil {
		t.Skip("Python fixture interpreter unavailable")
	}
	launch := scriptLaunch{Runtime: "python", ExecMode: "inline", Code: `import os, sys
assert os.environ["AIB_SCRIPT_RUN_ID"] == os.environ["AIB_RUN_ID"]
print('::aib:progress {"step":"work","percent":5}', flush=True)
print('::aib:progress {"step":"stderr"}', file=sys.stderr, flush=True)
print('::aib:progress {"step":"work","status":"done"}', end='')
`}
	r, c := scriptNodeFixture(t, t.TempDir(), &launch)
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	events := waitScriptNode(t, r, scriptTerminalEvent)
	var updates []string
	for i, event := range events {
		if event.Seq != i+1 {
			t.Fatal("out of order", events)
		}
		if event.Type == "progress" {
			updates = append(updates, string(event.Progress))
		}
	}
	if events[0].Type != "started" || events[len(events)-1].Status != "succeeded" ||
		strings.Join(updates, "\n") != "{\"percent\":5,\"step\":\"work\"}\n{\"status\":\"done\",\"step\":\"work\"}" {
		t.Fatal(events)
	}
}

func TestAIBScriptMilestonesAndProgressWire(t *testing.T) {
	const milestones = `[{"id":"fetch","label":"Fetch"}]`
	path := filepath.Join(t.TempDir(), "milestones.json")
	if err := os.WriteFile(path, []byte(milestones), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		args  []string
		path  string
		body  string
		stdin string
	}{
		{"inline", []string{"save", "--personal", "--name", "Import", "--runtime", "python", "--code-file", "-", "--milestones", milestones}, "/scripts", `{"code":"print(1)","milestones":[{"id":"fetch","label":"Fetch"}],"name":"Import","runtime":"python","scope":"personal"}`, "print(1)"},
		{"file", []string{"save", "--id", "scr_demo", "--expected-version", "1", "--milestones-file", path}, "/scripts/scr_demo", `{"expectedVersion":1,"milestones":[{"id":"fetch","label":"Fetch"}]}`, ""},
		{"clear", []string{"save", "--id", "scr_demo", "--milestones-file", "-"}, "/scripts/scr_demo", `{"milestones":[]}`, "[]"},
		{"progress", []string{"progress", "--step", "fetch", "--label", "Fetch", "--status", "running", "--percent", "0", "--detail", "0/48", "--milestones", milestones}, "/script-runs/srun_env/progress", `{"detail":"0/48","label":"Fetch","milestones":[{"id":"fetch","label":"Fetch"}],"percent":0,"status":"running","step":"fetch"}`, ""},
		{"run override", []string{"progress", "--run", "srun_explicit", "--step", "fetch", "--status", "done"}, "/script-runs/srun_explicit/progress", `{"status":"done","step":"fetch"}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1"+tc.path || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer asrun_fixture" {
					t.Error("unexpected progress request", r.Method, r.URL.Path)
				}
				var value any
				err := json.NewDecoder(r.Body).Decode(&value)
				actual, _ := json.Marshal(value)
				if err != nil || string(actual) != tc.body {
					t.Errorf("body = %s, err = %v", actual, err)
				}
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			defer server.Close()
			t.Setenv("AIB_SESSION_TOKEN", "asrun_fixture")
			t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
			t.Setenv("AIB_SCRIPT_RUN_ID", "srun_env")
			var out bytes.Buffer
			if err := RunAIB(context.Background(), append([]string{"script"}, tc.args...), strings.NewReader(tc.stdin), &out); err != nil || !strings.Contains(out.String(), `"ok":true`) {
				t.Fatal(err, out.String())
			}
		})
	}
	for _, args := range [][]string{
		{"progress", "--run", "../srun_bad"}, {"progress", "--run", "srun_valid", "--percent", "101"},
		{"save", "--id", "scr_demo", "--milestones", `null`}, {"save", "--id", "scr_demo", "--milestones", milestones, "--milestones-file", path},
	} {
		if err := RunAIB(context.Background(), append([]string{"script"}, args...), strings.NewReader(""), &bytes.Buffer{}); err == nil {
			t.Fatal("accepted invalid flags", args)
		}
	}
}
