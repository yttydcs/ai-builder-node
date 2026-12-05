package platform

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// This real child process records the public protocol request without contacting a provider.
func TestMultimodalProtocolPeer(t *testing.T) {
	if len(os.Args) < 3 {
		return
	}
	mode, capture := os.Args[len(os.Args)-2], os.Args[len(os.Args)-1]
	if !strings.HasPrefix(mode, "multimodal-peer-") {
		return
	}
	scan := bufio.NewScanner(os.Stdin)
	scan.Buffer(make([]byte, 65536), 8<<20)
	enc := json.NewEncoder(os.Stdout)
	send := func(value any) { _ = enc.Encode(value) }
	reply := func(id any, result any) { send(map[string]any{"jsonrpc": "2.0", "id": id, "result": result}) }
	for scan.Scan() {
		var req map[string]any
		if json.Unmarshal(scan.Bytes(), &req) != nil {
			os.Exit(2)
		}
		id, method := req["id"], stringValue(req, "method")
		if mode == "multimodal-peer-pi" {
			command := stringValue(req, "type")
			data := map[string]any{}
			if command == "get_state" {
				data["sessionId"] = "pi-attachment"
			}
			if command == "prompt" {
				if os.WriteFile(capture, scan.Bytes(), 0600) != nil {
					os.Exit(3)
				}
				send(map[string]any{"type": "response", "id": id, "command": command, "success": true, "data": data})
				// Real Pi echoes user messages including Base64 images in message_start/message_end before agent_settled.
				userMsg := map[string]any{"role": "user", "content": req["images"]}
				send(map[string]any{"type": "message_start", "message": userMsg})
				send(map[string]any{"type": "message_end", "message": userMsg})
				send(map[string]any{"type": "message_end", "message": map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "ok"}}}})
				send(map[string]any{"type": "agent_settled"})
				continue
			}
			send(map[string]any{"type": "response", "id": id, "command": command, "success": true, "data": data})
			continue
		}
		switch method {
		case "initialize":
			reply(id, map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"promptCapabilities": map[string]any{"image": mode == "multimodal-peer-acp"}}})
		case "initialized":
		case "thread/start":
			reply(id, map[string]any{"thread": map[string]any{"id": "thread-attachment"}})
		case "session/new":
			reply(id, map[string]any{"sessionId": "acp-attachment"})
		case "session/prompt", "turn/start":
			if os.WriteFile(capture, scan.Bytes(), 0600) != nil {
				os.Exit(3)
			}
			if method == "session/prompt" {
				reply(id, map[string]any{"stopReason": "end_turn"})
			} else {
				reply(id, map[string]any{"turn": map[string]any{"id": "turn-attachment"}})
				send(map[string]any{"method": "turn/completed", "params": map[string]any{"threadId": "thread-attachment", "turn": map[string]any{"id": "turn-attachment", "status": "completed"}}})
			}
		default:
			send(map[string]any{"id": id, "error": map[string]any{"code": -32601, "message": "unsupported fixture method"}})
		}
	}
	os.Exit(0)
}

func TestMultimodalNativeProtocolPayloads(t *testing.T) {
	for _, protocol := range []string{"codex", "acp", "acp-path-only", "pi"} {
		for _, scenario := range []string{"mixed", "image-only", "file-only"} {
			t.Run(protocol+"/"+scenario, func(t *testing.T) {
				cwd, _ := canonicalDirectory(t.TempDir())
				outside := t.TempDir()
				imagePath, filePath := filepath.Join(outside, "image.png"), filepath.Join(outside, "note.txt")
				pixels := bytes.Repeat([]byte("pixels"), 160000) // Base64 payload exceeds the old 1 MiB wire ceiling.
				if err := os.WriteFile(imagePath, pixels, 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filePath, []byte("note"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(cwd, "main.go"), []byte("package main"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(filepath.Join(cwd, "src"), 0700); err != nil {
					t.Fatal(err)
				}
				capture := filepath.Join(outside, "capture.json")
				exe, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				mode := protocol
				if mode == "acp-path-only" {
					mode = "acp-no-image"
				}
				profile := HarnessConfig{ID: "attachments", Command: exe, Args: []string{"-test.run=^TestMultimodalProtocolPeer$", "--", "multimodal-peer-" + mode, capture}}
				emit := func(string, string, map[string]any) error { return nil }
				var adapter Adapter
				switch protocol {
				case "codex":
					adapter, err = NewCodex(profile, cwd, emit)
				case "pi":
					adapter, err = NewPi(profile, cwd, emit)
				default:
					adapter, err = NewACP(profile, cwd, emit)
				}
				if err != nil {
					t.Fatal(err)
				}
				defer adapter.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if _, _, err := adapter.Open(ctx, ""); err != nil {
					t.Fatal(err)
				}
				input := PromptInput{FileReferences: []string{"main.go", "src", "missing", "../outside", "/absolute"}}
				if scenario != "file-only" {
					input.Attachments = append(input.Attachments, PromptAttachment{AssetID: "resource_image", Name: "image.png", MediaType: "image/png", Size: int64(len(pixels)), Path: imagePath})
				}
				if scenario != "image-only" {
					input.Attachments = append(input.Attachments, PromptAttachment{AssetID: "resource_file", Name: "note.txt", MediaType: "text/plain", Size: 4, Path: filePath})
				}
				if scenario == "mixed" {
					input.Text = "inspect these"
				}
				future, err := adapter.(promptInputAdapter).StartInput(ctx, input)
				if err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-future:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("prompt did not settle")
				}
				raw, err := os.ReadFile(capture)
				if err != nil {
					t.Fatal(err)
				}
				var request map[string]any
				if err := json.Unmarshal(raw, &request); err != nil {
					t.Fatal(err)
				}
				var text string
				var images []any
				switch protocol {
				case "codex":
					parts := arrayValue(objectValue(request, "params"), "input")
					text = stringValue(parts[0].(map[string]any), "text")
					localImages, mentions := 0, map[string]string{}
					for _, value := range parts {
						part := value.(map[string]any)
						if part["type"] == "localImage" {
							localImages++
							if part["path"] != imagePath {
								t.Fatal(part)
							}
						}
						if part["type"] == "mention" {
							mentions[stringValue(part, "name")] = stringValue(part, "path")
						}
					}
					wantImages := 1
					if scenario == "file-only" {
						wantImages = 0
					}
					wantMentions := 3
					if scenario == "image-only" {
						wantMentions = 2
					}
					if localImages != wantImages || len(mentions) != wantMentions || mentions["main.go"] != filepath.Join(cwd, "main.go") || mentions["src"] != filepath.Join(cwd, "src") {
						t.Fatal(localImages, mentions)
					}
					if scenario != "image-only" && mentions["note.txt"] != filePath {
						t.Fatal(mentions)
					}
				default:
					if protocol == "pi" {
						text = stringValue(request, "message")
						images = arrayValue(request, "images")
					} else {
						parts := arrayValue(objectValue(request, "params"), "prompt")
						text = stringValue(parts[0].(map[string]any), "text")
						images = parts[1:]
						if scenario != "file-only" && !strings.Contains(text, imagePath) {
							t.Fatal("ACP omitted local image path")
						}
					}
					wantImages := 1
					if protocol == "acp-path-only" || scenario == "file-only" {
						wantImages = 0
					}
					if len(images) != wantImages {
						t.Fatal("image blocks", len(images), wantImages)
					}
					if wantImages == 1 {
						block := images[0].(map[string]any)
						decoded, err := base64.StdEncoding.DecodeString(stringValue(block, "data"))
						if err != nil || !bytes.Equal(decoded, pixels) || block["type"] != "image" || block["mimeType"] != "image/png" {
							t.Fatal("incorrect image block")
						}
					}
				}
				if scenario != "mixed" && !strings.HasPrefix(text, "请查看所附内容。") {
					t.Fatal("missing attachment-only fallback", text)
				}
				if scenario == "mixed" && !strings.HasPrefix(text, "inspect these") {
					t.Fatal(text)
				}
				if scenario != "image-only" && (!strings.Contains(text, "<attached_files>") || !strings.Contains(text, filePath)) {
					t.Fatal("missing file path trailer", text)
				}
			})
		}
	}
}

type capturePromptAdapter struct {
	Adapter
	input PromptInput
}

func (a *capturePromptAdapter) StartInput(_ context.Context, input PromptInput) (<-chan error, error) {
	a.input = input
	done := make(chan error, 1)
	done <- nil
	return done, nil
}
func (a *capturePromptAdapter) Close() error { return nil }

func TestAttachmentRuntimeDownloadRetryCloseAndBounds(t *testing.T) {
	content := []byte("image-contents")
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/node/commands/command_image/attachments/resource_image" || r.Header.Get("Authorization") != "Bearer fixture-token" {
			t.Error("incorrect attachment request", r.URL.Path)
			w.WriteHeader(403)
			return
		}
		downloads.Add(1)
		w.Header().Set("Content-Length", fmt.Sprint(len(content)))
		_, _ = w.Write(content)
	}))
	defer server.Close()
	statePath := filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStore(statePath, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Enroll("machine_images", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	adapter := &capturePromptAdapter{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &Runtime{store: store, client: NewClient(server.URL, store), ctx: ctx, sessions: map[string]*ownedSession{"session_image": {adapter: adapter, ready: true, ctx: ctx, cancel: cancel}}, fatal: make(chan error, 1)}
	att := MessageAttachment{AssetID: "resource_image", Name: "../../unsafe\\name:\n.png", MediaType: "image/png", Size: int64(len(content))}
	c := Command{ID: "command_image", SessionID: "session_image", Type: "message", Payload: map[string]any{"text": "", "attachments": []MessageAttachment{att}, "fileReferences": []string{"main.go"}}}
	for i := 0; i < 2; i++ {
		future, err := r.beginPrompt(c)
		if err != nil {
			t.Fatal(err)
		}
		if err := <-future; err != nil {
			t.Fatal(err)
		}
	}
	if downloads.Load() != 1 || len(adapter.input.Attachments) != 1 || len(adapter.input.FileReferences) != 1 {
		t.Fatal(downloads.Load(), adapter.input)
	}
	path := adapter.input.Attachments[0].Path
	dir, _ := r.attachmentDirectory(c.SessionID)
	if filepath.Dir(path) != dir || !strings.HasPrefix(dir, statePath+".attachments") {
		t.Fatal("staged outside state directory", path)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatal(info.Mode())
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(dir)
		if err != nil || info.Mode().Perm() != 0700 {
			t.Fatal(info, err)
		}
	}
	if err := os.WriteFile(path, []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.stageAttachments(ctx, c, []MessageAttachment{att}); err != nil || downloads.Load() != 2 {
		t.Fatal(downloads.Load(), err)
	}
	if err := r.client.DownloadCommandAttachment(ctx, c.ID, att.AssetID, filepath.Join(dir, "bad"), att.Size-1); err == nil {
		t.Fatal("accepted oversized response")
	}
	if _, err := os.Stat(filepath.Join(dir, "bad")); !os.IsNotExist(err) {
		t.Fatal("bad download left file", err)
	}
	if err := r.execute(Command{Type: "close", SessionID: c.SessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("close retained attachments", err)
	}
	for _, value := range []any{[]MessageAttachment{{AssetID: "../escape", Size: 1}}, []MessageAttachment{{AssetID: "resource_image", Size: -1}}, []MessageAttachment{att, att}, "bad"} {
		if _, err := decodeAttachments(value); err == nil {
			t.Fatal("accepted invalid metadata", value)
		}
	}
	if _, err := r.attachmentDirectory("../escape"); err == nil {
		t.Fatal("accepted unsafe session path")
	}
	if _, err := promptImages([]PromptAttachment{{MediaType: "image/png", Path: path}}); err == nil {
		t.Fatal("missing native image silently ignored")
	}
}
