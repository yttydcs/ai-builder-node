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

func TestAIBFileCommands(t *testing.T) {
	const token = "asess_file_test"
	t.Setenv("AIB_SESSION_TOKEN", token)
	t.Setenv("AIB_PROJECT_ID", "project_current")
	content := bytes.Repeat([]byte("binary\x00\xff"), 200000)
	filepathRoot := t.TempDir()
	local := filepath.Join(filepathRoot, "original.bin")
	if err := os.WriteFile(local, content, 0600); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(filepathRoot, "download.bin")
	const asset = `{"id":"asset_test","name":"name.bin","size":1600000,"mediaType":"application/octet-stream","version":8}`
	var requests []string
	var uploads []string
	var versions []int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("missing bearer authentication")
		}
		if r.Method == "POST" && r.Header.Get("Idempotency-Key") == "" {
			t.Error("missing idempotency key")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/assets":
			io.WriteString(w, `{"assets":[`+asset+`]}`)
		case "POST /api/v1/assets":
			var input struct {
				ProjectID string `json:"projectId"`
				Name      string `json:"name"`
				Content   []byte `json:"contentBase64"`
			}
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil || !bytes.Equal(input.Content, content) {
				t.Error("upload did not preserve file bytes", err)
			}
			uploads = append(uploads, input.ProjectID+"/"+input.Name)
			w.WriteHeader(http.StatusCreated)
			io.WriteString(w, `{"asset":`+asset+`}`)
		case "GET /api/v1/assets/asset_test":
			io.WriteString(w, `{"asset":`+asset+`}`)
		case "GET /api/v1/assets/asset_test/content":
			w.Write(content)
		case "POST /api/v1/assets/asset_test/delete":
			var input struct {
				ExpectedVersion int `json:"expectedVersion"`
			}
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
			}
			versions = append(versions, input.ExpectedVersion)
			io.WriteString(w, `{"ok":true}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	run := func(expected string, args ...string) {
		t.Helper()
		var output bytes.Buffer
		if err := RunAIB(context.Background(), append([]string{"file"}, args...), strings.NewReader(""), &output); err != nil {
			t.Fatal(args, err)
		}
		if !strings.Contains(output.String(), expected) {
			t.Fatal(args, output.String())
		}
	}
	run("asset_test  1600000  application/octet-stream  name.bin", "list")
	run(`"assets": [`, "list", "--project", "project_explicit", "--format", "json")
	run("asset_test", "list", "--personal")
	run("asset_test", "upload", local, "--name", "alias.bin")
	run(`"asset": {`, "upload", local, "--personal", "--format", "json")
	run(destination, "download", "asset_test", "--out", destination)
	if downloaded, err := os.ReadFile(destination); err != nil || !bytes.Equal(downloaded, content) {
		t.Fatal("download changed or truncated bytes", err)
	}
	run(`"ok":true`, "delete", "asset_test")
	run(`"ok":true`, "delete", "asset_test", "--expected-version", "3")
	if want := []string{
		"GET /api/v1/assets?projectId=project_current",
		"GET /api/v1/assets?projectId=project_explicit",
		"GET /api/v1/assets",
		"POST /api/v1/assets",
		"POST /api/v1/assets",
		"GET /api/v1/assets/asset_test/content",
		"GET /api/v1/assets/asset_test",
		"POST /api/v1/assets/asset_test/delete",
		"POST /api/v1/assets/asset_test/delete",
	}; !reflect.DeepEqual(requests, want) {
		t.Fatal(requests)
	}
	if !reflect.DeepEqual(uploads, []string{"project_current/alias.bin", "/original.bin"}) || !reflect.DeepEqual(versions, []int{8, 3}) {
		t.Fatal(uploads, versions)
	}
}

func TestAIBFileDownloadFailurePreservesDestination(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "asess_file_test")
	destination := filepath.Join(t.TempDir(), "download.bin")
	if err := os.WriteFile(destination, []byte("existing file"), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/assets/asset_denied/content" {
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `{"error":{"code":"FORBIDDEN","message":"File access denied"}}`)
			return
		}
		w.Header().Set("Content-Length", "100")
		io.WriteString(w, "truncated")
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	for id, message := range map[string]string{"asset_denied": "FORBIDDEN", "asset_truncated": "unexpected EOF"} {
		err := RunAIB(context.Background(), []string{"file", "download", id, "--out", destination}, strings.NewReader(""), io.Discard)
		if err == nil || !strings.Contains(err.Error(), message) {
			t.Fatal(id, err)
		}
		if content, err := os.ReadFile(destination); err != nil || string(content) != "existing file" {
			t.Fatal(id, "destination was changed", err)
		}
	}
}

func TestAIBFileValidatesArgumentsBeforeAuthentication(t *testing.T) {
	t.Setenv("AIB_SESSION_TOKEN", "")
	for _, args := range [][]string{
		{"list", "--project", "project_a", "--personal"},
		{"upload"},
		{"download", "asset_a"},
		{"download", "../escape", "--out", "out"},
		{"delete", "asset_a", "--expected-version", "0"},
	} {
		err := RunAIB(context.Background(), append([]string{"file"}, args...), strings.NewReader(""), io.Discard)
		if err == nil || strings.Contains(err.Error(), "sign in") {
			t.Fatal(args, err)
		}
	}
}
