package platform

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestStorageRelayURL(t *testing.T) {
	for _, tt := range []struct {
		origin, scheme string
		insecure       bool
	}{
		{"https://controller.test", "wss", false},
		{"http://localhost:80", "ws", false},
		{"http://127.0.0.1:80", "ws", false},
		{"http://[::1]:80", "ws", false},
		{"http://controller.test", "", false},
		{"http://controller.test", "ws", true},
	} {
		url, err := storageRelayURL(tt.origin, "machine_storage", tt.insecure)
		if tt.scheme == "" {
			if err == nil {
				t.Fatalf("accepted insecure origin %s", tt.origin)
			}
		} else if err != nil || url.Scheme != tt.scheme || url.Path != "/api/v1/machines/machine_storage/storage-relay" {
			t.Fatalf("%s: %v, %v", tt.origin, url, err)
		}
	}
}

func TestStorageRelayStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	const token = "test-storage-token"
	payload := bytes.Repeat([]byte{0x00, 0xff, 0x74, 0x04, 0x31, 0x85, 0x12}, 800000)
	hash := sha256.Sum256(payload)
	sockets := make(chan *websocket.Conn, 1)
	receipts := make(chan storageReceipt, 1)
	readBytes := make(chan []byte, 1)
	uploadStarted := make(chan struct{}, 1)
	releaseUpload := make(chan struct{})
	const offset, length = 51027, 300007
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer "+token {
			t.Error("missing Node authorization")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch req.Method + " " + req.URL.Path {
		case "GET /api/v1/machines/machine_storage/storage-relay":
			conn, err := websocket.Accept(w, req, nil)
			if err != nil {
				t.Error(err)
				return
			}
			select {
			case sockets <- conn:
			case <-ctx.Done():
				conn.CloseNow()
			}
		case "GET /api/v1/node/storage-transfers/write":
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Write(payload[:1<<20])
			w.(http.Flusher).Flush()
			uploadStarted <- struct{}{}
			select {
			case <-releaseUpload:
				w.Write(payload[1<<20:])
			case <-ctx.Done():
			}
		case "GET /api/v1/node/storage-transfers/truncated":
			w.Header().Set("Content-Length", "100")
			io.WriteString(w, "partial")
		case "GET /api/v1/node/storage-transfers/replace":
			io.WriteString(w, "replacement")
		case "POST /api/v1/node/storage-transfers/write/complete",
			"POST /api/v1/node/storage-transfers/truncated/complete",
			"POST /api/v1/node/storage-transfers/replace/complete":
			if req.Header.Get("Content-Type") != "application/json" {
				t.Error("upload receipt was not JSON")
			}
			var receipt storageReceipt
			if err := json.NewDecoder(req.Body).Decode(&receipt); err != nil {
				t.Error(err)
			}
			select {
			case receipts <- receipt:
			case <-ctx.Done():
			}
			w.WriteHeader(http.StatusNoContent)
		case "POST /api/v1/node/storage-transfers/read":
			mtime, err := strconv.ParseInt(req.Header.Get("X-Storage-Mtime-Ms"), 10, 64)
			if err != nil || mtime <= 0 || req.Header.Get("Content-Type") != "application/octet-stream" ||
				req.Header.Get("X-Storage-Total-Size") != strconv.Itoa(len(payload)) || req.ContentLength != length {
				t.Error("invalid binary read metadata")
			}
			data, err := io.ReadAll(req.Body)
			if err != nil {
				t.Error(err)
			}
			select {
			case readBytes <- data:
			case <-ctx.Done():
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected storage request %s %s", req.Method, req.URL.Path)
			http.NotFound(w, req)
		}
	}))
	defer server.Close()
	// A failed assertion must also release a blocked upload handler.
	defer cancel()
	r, err := NewRuntime(storageTestConfig(server.URL), filepath.Join(t.TempDir(), "node-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.store.Close()
	if err := r.store.Enroll("machine_storage", token); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		r.storageRelayLoop(ctx)
	}()
	defer func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("storage relay did not stop after cancellation")
		}
	}()
	conn := awaitStorageTest(t, ctx, sockets)
	defer conn.CloseNow()
	var hello storageHello
	if err := wsjson.Read(ctx, conn, &hello); err != nil {
		t.Fatal(err)
	}
	if hello.Type != "hello" || hello.ProtocolVersion != 1 || hello.InstanceID != r.instance || hello.Storage == nil || hello.Storage.StorageDir != r.cfg.StorageDir {
		t.Fatalf("unexpected storage hello: %+v", hello)
	}
	if err := wsjson.Write(ctx, conn, storageHello{Type: "hello_ack", ProtocolVersion: 1}); err != nil {
		t.Fatal(err)
	}
	nextID := 0
	rpc := func(req storageRequest, code string) storageResponse {
		t.Helper()
		nextID++
		req.Type, req.ID = "req", fmt.Sprintf("req_%d", nextID)
		if err := wsjson.Write(ctx, conn, req); err != nil {
			t.Fatal(err)
		}
		var res storageResponse
		if err := wsjson.Read(ctx, conn, &res); err != nil {
			t.Fatal(err)
		}
		if res.Type != "res" || res.ID != req.ID || res.OK != (code == "") || res.Code != code {
			t.Fatalf("%s returned %+v, want code %q", req.Op, res, code)
		}
		return res
	}
	base := "volumes/team"
	rpc(storageRequest{Op: "mkdir", BasePath: base, RelPath: "/z-dir/child"}, "")
	rpc(storageRequest{Op: "open_read", BasePath: base, RelPath: "missing.bin", TransferID: "missing", Length: -1}, "NOT_FOUND")
	rpc(storageRequest{Op: "open_read", BasePath: t.TempDir(), RelPath: "outside.bin", TransferID: "outside"}, "STORAGE_PATH_FORBIDDEN")
	rpc(storageRequest{Op: "open_write", BasePath: base, RelPath: "a.bin", TransferID: "write"}, "")
	awaitStorageTest(t, ctx, uploadStarted)
	report := rpc(storageRequest{Op: "disk_usage"}, "").Disk
	if report == nil || report.StorageDir != r.cfg.StorageDir {
		t.Fatal("disk report missing during upload")
	}
	rpc(storageRequest{Op: "stat", BasePath: base, RelPath: "a.bin"}, "NOT_FOUND")
	pending := rpc(storageRequest{Op: "readdir", BasePath: base}, "").Entries
	if pending == nil || len(*pending) != 1 || (*pending)[0].Name != "z-dir" {
		t.Fatalf("in-progress upload appeared in the listing: %v", pending)
	}
	close(releaseUpload)
	receipt := awaitStorageTest(t, ctx, receipts)
	if !receipt.OK || receipt.Size != int64(len(payload)) || receipt.SHA256 != hex.EncodeToString(hash[:]) || receipt.MtimeUnixMS <= 0 {
		t.Fatalf("invalid write receipt: %+v", receipt)
	}
	rpc(storageRequest{Op: "open_write", BasePath: base, RelPath: "a.bin", TransferID: "conflict"}, "CONFLICT")
	entries := rpc(storageRequest{Op: "readdir", BasePath: base, RelPath: "/"}, "").Entries
	if entries == nil || len(*entries) != 2 || !(*entries)[0].IsDir || (*entries)[0].Name != "z-dir" ||
		(*entries)[1].Name != "a.bin" || (*entries)[1].Size != int64(len(payload)) || (*entries)[1].ETag == "" {
		t.Fatalf("invalid sorted directory listing: %v", entries)
	}
	open := rpc(storageRequest{Op: "open_read", BasePath: base, RelPath: "a.bin", TransferID: "read", Offset: offset, Length: length}, "")
	if open.Entry == nil || open.Entry.MtimeUnixMS != receipt.MtimeUnixMS || open.Entry.Size != int64(len(payload)) {
		t.Fatalf("incorrect open_read metadata: %+v", open.Entry)
	}
	if actual := awaitStorageTest(t, ctx, readBytes); !bytes.Equal(actual, payload[offset:offset+length]) {
		t.Fatal("incorrect ranged read bytes")
	}
	rpc(storageRequest{Op: "open_write", BasePath: base, RelPath: "a.bin", TransferID: "truncated", Overwrite: true}, "")
	if failed := awaitStorageTest(t, ctx, receipts); failed.OK || !strings.Contains(failed.Error, "unexpected EOF") {
		t.Fatalf("missing failure receipt: %+v", failed)
	}
	entry := rpc(storageRequest{Op: "stat", BasePath: base, RelPath: "a.bin"}, "").Entry
	if entry == nil || entry.Size != int64(len(payload)) || entry.ETag != open.Entry.ETag {
		t.Fatalf("failed upload changed existing file: %+v", entry)
	}
	rpc(storageRequest{Op: "open_write", BasePath: base, RelPath: "a.bin", TransferID: "replace", Overwrite: true}, "")
	if replaced := awaitStorageTest(t, ctx, receipts); !replaced.OK || replaced.Size != int64(len("replacement")) {
		t.Fatalf("overwrite failed: %+v", replaced)
	}
	rpc(storageRequest{Op: "rename", BasePath: base, RelPath: "a.bin", ToRelPath: "created/path/moved.bin"}, "")
	moved := filepath.Join(r.cfg.StorageDir, "volumes", "team", "created", "path", "moved.bin")
	if contents, err := os.ReadFile(moved); err != nil || string(contents) != "replacement" {
		t.Fatalf("renamed file unreadable: %v", err)
	}
	rpc(storageRequest{Op: "delete", BasePath: base, RelPath: "created", Recursive: true}, "")
	rpc(storageRequest{Op: "delete", BasePath: base, RelPath: "z-dir", Recursive: true}, "")
	entries = rpc(storageRequest{Op: "readdir", BasePath: base}, "").Entries
	if entries == nil || len(*entries) != 0 {
		t.Fatalf("unexpected entries after deletion: %v", entries)
	}
}

func awaitStorageTest[T any](t *testing.T, ctx context.Context, result <-chan T) T {
	t.Helper()
	select {
	case value := <-result:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}
