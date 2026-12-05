package platform

import (
	"bytes"
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAIBDriveCommands(t *testing.T) {
	const token = "asess_drive_fixture"
	const remote = "/folder/file + 测试.bin"
	payload := bytes.Repeat([]byte("drive\x00\xff"), 750000)
	sum := sha256.Sum256(payload)
	t.Setenv("AIB_SESSION_TOKEN", token)
	dir := t.TempDir()
	source := filepath.Join(dir, "source.bin")
	destination := filepath.Join(dir, "local.bin")
	if err := os.WriteFile(source, payload, 0600); err != nil {
		t.Fatal(err)
	}
	objectStore := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("Drive pull forwarded Controller credentials")
		}
		w.Write(payload)
	}))
	defer objectStore.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("Drive command omitted authorization")
		}
		query := r.URL.Query()
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/storage/volumes":
			io.WriteString(w, `{"volumes":[{"id":"vol_home_user","slug":"home","name":"Personal","writable":true}]}`)
		case "GET /api/v1/storage/volumes/vol_home_user/entries":
			if query.Get("path") != "/" && query.Get("path") != "/folder" {
				t.Errorf("unexpected list path %q", query.Get("path"))
			}
			io.WriteString(w, `{"entries":[{"name":"sample","isDir":true},{"name":"some.bin","size":25}]}`)
		case "GET /api/v1/storage/volumes/vol_home_user/content":
			if query.Get("path") != remote {
				t.Error("Drive pull path was not preserved")
			}
			http.Redirect(w, r, objectStore.URL+"/object", http.StatusFound)
		case "PUT /api/v1/storage/volumes/vol_home_user/upload":
			if query.Get("path") != remote || query.Get("overwrite") != "true" {
				t.Error("Drive push query did not match CLI arguments")
			}
			if r.Header.Get("Content-Type") != "application/octet-stream" || r.ContentLength != int64(len(payload)) {
				t.Error("Drive push did not send a binary body of the expected length")
			}
			hash := sha256.New()
			if n, err := io.Copy(hash, r.Body); err != nil || n != int64(len(payload)) || !bytes.Equal(hash.Sum(nil), sum[:]) {
				t.Errorf("Drive push changed the binary payload: %d bytes, %v", n, err)
			}
			w.WriteHeader(http.StatusCreated)
			io.WriteString(w, `{"entry":{"name":"file + 测试.bin"}}`)
		default:
			t.Errorf("unexpected Drive route %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer api.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", api.URL)
	run := func(want string, args ...string) {
		t.Helper()
		var out bytes.Buffer
		if err := RunAIB(t.Context(), append([]string{"file"}, args...), strings.NewReader(""), &out); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), want) {
			t.Fatalf("file %s output = %s", args[0], out.String())
		}
	}
	run("vol_home_user  home  Personal", "volumes")
	run(`"writable": true`, "volumes", "--format", "json")
	run("sample/\n25  some.bin", "ls", "home")
	run(`"entries": [`, "ls", "vol_home_user", "folder", "--format", "json")
	run(destination, "pull", "home", remote, "--out", destination)
	if data, err := os.ReadFile(destination); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("Drive pull changed the binary payload: %v", err)
	}
	run(`"entry": {`, "push", source, "vol_home_user", remote, "--overwrite", "--format", "json")
}
