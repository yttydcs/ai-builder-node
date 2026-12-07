package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestAIBTableCommands(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "asess_table_fixture")
	t.Setenv("AIB_PROJECT_ID", "project_current")
	var mu sync.Mutex
	var requests []string
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		if r.Header.Get("Authorization") != "Bearer asess_table_fixture" {
			t.Error("missing runtime identity")
		}
		var body map[string]any
		if r.Method == "POST" {
			if r.Header.Get("Idempotency-Key") == "" {
				t.Error("missing write idempotency key")
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
		}
		bodies = append(bodies, body)
		switch r.URL.Path {
		case "/api/v1/tables/tbl_test/query":
			io.WriteString(w, `{"rows":[{"id":"row_x","cells":{"col_x":"支付\n成功","col_y":12}}],"nextCursor":"cursor_fixture"}`)
		case "/api/v1/tables/tbl_test":
			io.WriteString(w, `{"table":{"id":"tbl_test","columns":[{"id":"col_x","name":"标题"},{"id":"col_y","name":"Amount"}]}}`)
		default:
			io.WriteString(w, `{"ok":true}`)
		}
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	run := func(input string, args ...string) string {
		t.Helper()
		var output bytes.Buffer
		if err := RunAIB(context.Background(), append([]string{"table"}, args...), strings.NewReader(input), &output); err != nil {
			t.Fatal(args, err)
		}
		return output.String()
	}
	run("", "list")
	run("", "list", "--personal")
	run("", "create", "Example", "--project", "project_explicit", "--description", "notes")
	run("", "schema", "tbl_test")
	query := run("", "query", "tbl_test", "--filter", `{"column":"标题","op":"contains","value":"支付"}`, "--sort", `[{"column":"Amount","direction":"desc"}]`, "--min-revision", "8")
	if query != "row_id\t标题\tAmount\nrow_x\t支付\\n成功\t12\nnextCursor\tcursor_fixture\n" {
		t.Fatal(query)
	}
	if raw := run("", "query", "tbl_test", "--cursor", "cursor_fixture", "--format", "json"); !strings.Contains(raw, `"nextCursor":"cursor_fixture"`) {
		t.Fatal(raw)
	}
	run("", "get", "tbl_test", "row_x")
	run(`[{"标题":"支付"}]`, "append", "tbl_test", "--file", "-")
	run("", "upsert", "tbl_test", "--data", `[{"标题":"支付","Amount":2}]`, "--key-column", "标题")
	run(`{"patches":[{"rowId":"row_x","cells":{"Amount":2}}]}`, "patch", "tbl_test", "--file", "-")
	run("", "claim", "tbl_test", "--limit", "10", "--lease-seconds", "90")
	run("", "release", "tbl_test", "--claim-token", "tclaim_fixture", "--row", "row_x")
	run("", "delete-rows", "tbl_test", "--row", "row_x", "--row", "row_y")
	if raw := run("", "delete", "tbl_test", "--format", "json"); raw != "{\"ok\":true}\n" {
		t.Fatal(raw)
	}

	mu.Lock()
	defer mu.Unlock()
	expected := []string{
		"GET /api/v1/tables?projectId=project_current&scope=project", "GET /api/v1/tables?scope=personal", "POST /api/v1/tables",
		"GET /api/v1/tables/tbl_test", "POST /api/v1/tables/tbl_test/query", "GET /api/v1/tables/tbl_test", "POST /api/v1/tables/tbl_test/query",
		"GET /api/v1/tables/tbl_test/rows/row_x", "POST /api/v1/tables/tbl_test/rows/append", "POST /api/v1/tables/tbl_test/rows/upsert",
		"POST /api/v1/tables/tbl_test/rows/patch", "POST /api/v1/tables/tbl_test/rows/claim", "POST /api/v1/tables/tbl_test/rows/release",
		"POST /api/v1/tables/tbl_test/rows/delete", "POST /api/v1/tables/tbl_test/delete",
	}
	if !reflect.DeepEqual(requests, expected) {
		t.Fatal(requests)
	}
	if bodies[2]["projectId"] != "project_explicit" || bodies[4]["minRevision"] != float64(8) ||
		bodies[4]["filter"].(map[string]any)["value"] != "支付" || bodies[8]["rows"].([]any)[0].(map[string]any)["标题"] != "支付" ||
		bodies[9]["keyColumn"] != "标题" || bodies[11]["leaseSeconds"] != float64(90) || bodies[12]["claimToken"] != "tclaim_fixture" ||
		!reflect.DeepEqual(bodies[13]["rowIds"], []any{"row_x", "row_y"}) || bodies[14] == nil || len(bodies[14]) != 0 {
		t.Fatal(bodies)
	}
}

func TestAIBTableInputValidation(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "")
	for _, args := range [][]string{
		{"table", "query", "../bad"},
		{"table", "create", "--project", "project_a", "--personal"},
		{"table", "append", "tbl_x", "--file", "-", "--data", "[]"},
		{"table", "get", "tbl_x"},
		{"table", "delete-rows", "tbl_x"},
		{"table", "delete", "row_x"},
		{"table", "delete", "tbl_"},
		{"table", "release", "tbl_x"},
	} {
		err := RunAIB(context.Background(), args, strings.NewReader(""), io.Discard)
		if err == nil || strings.Contains(err.Error(), "sign in") {
			t.Fatal(args, err)
		}
	}
}

func TestAIBTableCompactEscapesTerminalControls(t *testing.T) {
	raw := json.RawMessage(`{"columns":[{"id":"col_example","name":"Name\u001b[31m"}],"rows":[{"id":"row_example\u0007","cells":{"col_example":"A\u009b2J\tB\nC"}}],"nextCursor":"cursor\u007f"}`)
	var out bytes.Buffer
	if err := printAIBTablePage(context.Background(), nil, &out, "tbl_example", raw); err != nil {
		t.Fatal(err)
	}
	want := "row_id\tName\\x1b[31m\nrow_example\\a\tA\\u009b2J\\tB\\nC\nnextCursor\tcursor\\x7f\n"
	if out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}
}
