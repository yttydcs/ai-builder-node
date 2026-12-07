package platform

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func v2Profile(t *testing.T, protocol, mode string) HarnessConfig {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return HarnessConfig{ID: "v2-peer", Name: "Explicit public protocol test peer", Protocol: protocol, Command: executable, Args: []string{"-test.run=^TestHarnessV2Peer$", "--", mode}}
}

func TestHarnessV2Peer(t *testing.T) {
	mode := os.Args[len(os.Args)-1]
	if !strings.HasPrefix(mode, "v2-peer-") {
		return
	}
	cwd, _ := os.Getwd()
	encoder := json.NewEncoder(os.Stdout)
	send := func(value any) { _ = encoder.Encode(value) }
	reply := func(id, result any) { send(map[string]any{"jsonrpc": "2.0", "id": id, "result": result}) }
	notify := func(method string, params any) { send(map[string]any{"method": method, "params": params}) }
	thread := func(id string) map[string]any {
		directory := cwd
		if id == "foreign" {
			directory = os.TempDir()
		}
		if id == "child" {
			directory = filepath.Join(cwd, "nested")
		}
		return map[string]any{"id": id, "name": "Native history", "cwd": directory, "updatedAt": 1732830000}
	}
	selectedACPModel := "peer-small"
	settings := func() map[string]any {
		return map[string]any{"configOptions": []any{map[string]any{"id": "model", "category": "model", "type": "select", "currentValue": selectedACPModel, "options": []any{map[string]any{"value": "peer-small", "name": "Small"}, map[string]any{"value": "peer-reasoning", "name": "Reasoning"}}}}}
	}
	stateFile := filepath.Join(cwd, "native-pi-session.jsonl")
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 65536), 1<<20)
	for scanner.Scan() {
		var request map[string]any
		if json.Unmarshal(scanner.Bytes(), &request) != nil {
			os.Exit(2)
		}
		id, method := request["id"], stringValue(request, "method")
		params := objectValue(request, "params")
		if mode == "v2-peer-pi" {
			command := stringValue(request, "type")
			data := map[string]any{}
			switch command {
			case "get_available_models":
				data["models"] = []any{map[string]any{"provider": "peer", "id": "small", "name": "Small"}, map[string]any{"provider": "peer", "id": "reasoning", "name": "Reasoning"}}
			case "get_commands":
				data["commands"] = []any{map[string]any{"name": "skill:peer-review", "source": "skill", "description": "Review"}, map[string]any{"name": "test", "source": "extension"}}
			case "get_state":
				data = map[string]any{"sessionId": "pi-native", "sessionFile": stateFile, "isStreaming": false, "isCompacting": false}
			case "get_messages":
				data["messages"] = []any{map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "Prior user"}}}, map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "Prior assistant"}}}}
			case "set_model":
				data = map[string]any{"provider": request["provider"], "id": request["modelId"]}
			case "prompt":
				send(map[string]any{"type": "response", "id": id, "command": command, "success": true, "data": map[string]any{"disposition": "handled"}})
				continue
			}
			send(map[string]any{"type": "response", "id": id, "command": command, "success": true, "data": data})
			continue
		}
		switch method {
		case "initialize":
			if mode == "v2-peer-acp" {
				reply(id, map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"loadSession": true, "sessionCapabilities": map[string]any{"list": map[string]any{}}}})
			} else {
				reply(id, map[string]any{"serverInfo": map[string]any{"version": "peer"}})
			}
		case "initialized":
		case "model/list":
			if mode == "v2-peer-unsupported" {
				send(map[string]any{"id": id, "error": map[string]any{"code": -32601, "message": "Method not found"}})
				continue
			}
			reply(id, map[string]any{"data": []any{map[string]any{"id": "peer-small", "model": "peer-small", "displayName": "Small", "isDefault": true}, map[string]any{"id": "peer-reasoning", "model": "peer-reasoning", "displayName": "Reasoning"}}, "nextCursor": nil})
		case "skills/list":
			if mode == "v2-peer-unsupported" {
				send(map[string]any{"id": id, "error": map[string]any{"code": -32601, "message": "Method not found"}})
				continue
			}
			reply(id, map[string]any{"data": []any{map[string]any{"cwd": cwd, "skills": []any{map[string]any{"name": "peer-review", "path": filepath.Join(cwd, ".agents", "skills", "peer-review", "SKILL.md"), "description": "Review the project", "enabled": true}}}}})
		case "thread/list":
			if mode == "v2-peer-unsupported" {
				send(map[string]any{"id": id, "error": map[string]any{"code": -32601, "message": "Method not found"}})
				continue
			}
			indexedOnly := boolValue(params, "useStateDbOnly")
			if mode == "v2-peer-no-indexed-list" && indexedOnly {
				send(map[string]any{"id": id, "error": map[string]any{"code": -32602, "message": "Unknown field useStateDbOnly"}})
				continue
			}
			if mode != "v2-peer-no-indexed-list" && !indexedOnly {
				send(map[string]any{"id": id, "error": map[string]any{"code": -32602, "message": "Test requires explicit indexed-only listing"}})
				continue
			}
			reply(id, map[string]any{"data": []any{thread("native-v2"), thread("foreign")}, "nextCursor": nil})
		case "thread/read":
			reply(id, map[string]any{"thread": thread(stringValue(params, "threadId"))})
		case "thread/items/list":
			reply(id, map[string]any{"data": []any{map[string]any{"turnId": "old", "item": map[string]any{"type": "userMessage", "content": []any{map[string]any{"type": "text", "text": "Prior user"}}}}, map[string]any{"turnId": "old", "item": map[string]any{"type": "agentMessage", "text": "Prior assistant"}}, map[string]any{"turnId": "old", "item": map[string]any{"type": "toolResult", "text": "not conversation text"}}}, "nextCursor": nil})
		case "thread/start", "thread/resume":
			value := thread("native-v2")
			if method == "thread/resume" {
				value["id"] = stringValue(params, "threadId")
				if mode == "v2-peer-cwd-switch" {
					value["cwd"] = os.TempDir()
				}
				value["turns"] = []any{map[string]any{"items": []any{map[string]any{"type": "userMessage", "content": []any{map[string]any{"type": "text", "text": "Prior user"}}}, map[string]any{"type": "agentMessage", "text": "Prior assistant"}}}}
			}
			reply(id, map[string]any{"thread": value})
		case "turn/start":
			parts := arrayValue(params, "input")
			selected := ""
			for _, raw := range parts {
				part, _ := raw.(map[string]any)
				if stringValue(part, "type") == "skill" {
					selected = stringValue(part, "name")
					if stringValue(part, "path") != filepath.Join(cwd, ".agents", "skills", "peer-review", "SKILL.md") {
						os.Exit(3)
					}
				}
			}
			reply(id, map[string]any{"turn": map[string]any{"id": "turn-v2"}})
			notify("item/agentMessage/delta", map[string]any{"threadId": "native-v2", "turnId": "turn-v2", "delta": "model=" + stringValue(params, "model") + " skill=" + selected})
			notify("turn/completed", map[string]any{"threadId": "native-v2", "turn": map[string]any{"id": "turn-v2", "status": "completed"}})
		case "session/new", "session/load":
			if method == "session/load" {
				notify("session/update", map[string]any{"sessionId": stringValue(params, "sessionId"), "update": map[string]any{"sessionUpdate": "user_message_chunk", "content": map[string]any{"type": "text", "text": "Prior user"}}})
				notify("session/update", map[string]any{"sessionId": stringValue(params, "sessionId"), "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "Prior assistant"}}})
			}
			value := settings()
			value["sessionId"] = "acp-native"
			value["availableCommands"] = []any{map[string]any{"name": "test", "description": "Run tests"}}
			reply(id, value)
		case "session/list":
			reply(id, map[string]any{"sessions": []any{map[string]any{"sessionId": "acp-native", "cwd": cwd, "title": "ACP native"}, map[string]any{"sessionId": "foreign", "cwd": os.TempDir(), "title": "Foreign"}}})
		case "session/set_config_option":
			selectedACPModel = stringValue(params, "value")
			reply(id, settings())
		case "session/prompt":
			reply(id, map[string]any{"stopReason": "end_turn"})
		default:
			send(map[string]any{"id": id, "error": map[string]any{"code": -32601, "message": "Method not found"}})
		}
	}
	os.Exit(0)
}

func TestV2CodexInspectionModelsSkillsAndScopedHistory(t *testing.T) {
	ctx := nativeContext(t)
	cwd := t.TempDir()
	profile := v2Profile(t, "codex-app-server", "v2-peer-codex")
	catalog, err := inspectNative(ctx, profile, cwd, InspectionRequest{Kind: "catalog", Limit: 30})
	if err != nil || len(catalog.Models) != 2 || len(catalog.Tokens) != 1 || !catalog.Capabilities.ModelSelection || !catalog.Capabilities.NativeSessions {
		t.Fatalf("catalog: %+v %v", catalog, err)
	}
	if catalog.Tokens[0].Prefix != "$" || strings.Contains(catalog.Tokens[0].ID, cwd) {
		t.Fatal("skill did not use an opaque catalog identity")
	}
	page, err := inspectNative(ctx, profile, cwd, InspectionRequest{Kind: "native_sessions", Limit: 30, ProjectID: "project"})
	if err != nil || len(page.NativeSessions) != 1 || len(page.Warnings) == 0 {
		t.Fatalf("session scope: %+v %v", page, err)
	}
	detail, err := inspectNative(ctx, profile, cwd, InspectionRequest{Kind: "native_session", NativeSessionID: "native-v2", Limit: 30, ProjectID: "project"})
	if err != nil || detail.NativeSession == nil || len(detail.NativeSession.Messages) != 2 || detail.NativeSession.Messages[0].Text != "Prior user" {
		t.Fatalf("history: %+v %v", detail, err)
	}
	if _, err = inspectNative(ctx, profile, cwd, InspectionRequest{Kind: "native_session", NativeSessionID: "foreign", Limit: 30, ProjectID: "project"}); err == nil {
		t.Fatal("foreign history exposed")
	}
}

func TestV2CodexSelectedModelSkillsResumeAndFallback(t *testing.T) {
	ctx := nativeContext(t)
	cwd := t.TempDir()
	profile := v2Profile(t, "codex-app-server", "v2-peer-codex")
	sink := newNativeSink()
	adapter, _ := NewCodex(profile, cwd, sink.emit)
	c := adapter.(*Codex)
	defer c.Close()
	if err := c.Configure(SessionOptions{ModelID: "peer-small", ProjectID: "project"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Open(ctx, "native-v2"); err != nil {
		t.Fatal(err)
	}
	if sink.wait(t, "user_message").text != "Prior user" || sink.wait(t, "assistant_message").text != "Prior assistant" {
		t.Fatal("resume lost native history")
	}
	catalog, err := c.Catalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	future, err := c.StartMessage(ctx, "$peer-review Review", "peer-reasoning", []string{catalog.Tokens[0].ID})
	if err != nil {
		t.Fatal(err)
	}
	if err = <-future; err != nil {
		t.Fatal(err)
	}
	if got := sink.wait(t, "assistant_delta").text; got != "model=peer-reasoning skill=peer-review" {
		t.Fatalf("native input %q", got)
	}
	if _, err = c.StartMessage(ctx, "invalid skill", "", []string{"skill-not-offered"}); err == nil {
		t.Fatal("accepted an arbitrary skill reference")
	}
	fallbackTurn, err := c.StartMessage(ctx, "fixture fallback model", "not-offered", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-fallbackTurn; err != nil {
		t.Fatal(err)
	}
	if got := sink.wait(t, "assistant_delta").text; got != "model=peer-small skill=" {
		t.Fatalf("unexpected fallback submission %q", got)
	}
	fallback := c.takeModelFallback()
	if fallback == nil || fallback.requested != "not-offered" || fallback.actual.ModelID != "peer-small" || fallback.actual.State != "confirmed" {
		t.Fatal("fallback receipt did not reflect the submitted model", fallback)
	}
	foreign, _ := NewCodex(profile, cwd, newNativeSink().emit)
	defer foreign.Close()
	if _, _, err = foreign.Open(ctx, "foreign"); err == nil {
		t.Fatal("foreign native resume accepted")
	}
}

func TestV2ACPAndPiCatalogsUseNativeSemantics(t *testing.T) {
	ctx := nativeContext(t)
	cwd := t.TempDir()
	profile := v2Profile(t, "acp", "v2-peer-acp")
	before, err := inspectNative(ctx, profile, cwd, InspectionRequest{Kind: "catalog", Limit: 30})
	if err != nil || before.Capabilities != (InspectionCapabilities{}) || len(before.Warnings) == 0 {
		t.Fatalf("ACP invented pre-session models: %+v %v", before, err)
	}
	a, _ := NewACP(profile, cwd, newNativeSink().emit)
	defer a.Close()
	if _, _, err = a.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	catalog, err := a.(*ACP).Catalog(ctx)
	if err != nil || len(catalog.Models) != 2 || len(catalog.Tokens) != 1 || catalog.Tokens[0].Prefix != "/" {
		t.Fatalf("ACP catalog %+v %v", catalog, err)
	}
	future, err := a.(*ACP).StartMessage(ctx, "/test", "peer-reasoning", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = <-future; err != nil {
		t.Fatal(err)
	}
	catalog, err = a.(*ACP).Catalog(ctx)
	if err != nil || len(catalog.Models) < 2 || !catalog.Models[1].IsDefault {
		t.Fatalf("ACP did not retain its confirmed native selection: %+v %v", catalog, err)
	}
	piProfile := v2Profile(t, "pi-rpc", "v2-peer-pi")
	piCatalog, err := inspectNative(ctx, piProfile, cwd, InspectionRequest{Kind: "catalog", Limit: 30})
	if err != nil || len(piCatalog.Models) != 2 || piCatalog.Models[0].ID != "peer/small" || piCatalog.Tokens[0].InsertText != "/skill:peer-review" {
		t.Fatalf("Pi catalog %+v %v", piCatalog, err)
	}
	unsupported, err := inspectNative(ctx, piProfile, cwd, InspectionRequest{Kind: "native_sessions", Limit: 30})
	if err != nil || unsupported.Capabilities.NativeSessions || len(unsupported.Warnings) == 0 {
		t.Fatal("Pi fabricated enumeration")
	}
	pi, _ := NewPi(piProfile, cwd, newNativeSink().emit)
	defer pi.Close()
	if err = pi.(*Pi).Configure(SessionOptions{ModelID: "peer/reasoning"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err = pi.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
}

func TestV2CodexResumeRevalidatesReturnedDirectory(t *testing.T) {
	cwd := t.TempDir()
	adapter, _ := NewCodex(v2Profile(t, "codex-app-server", "v2-peer-cwd-switch"), cwd, newNativeSink().emit)
	defer adapter.Close()
	if _, _, err := adapter.Open(nativeContext(t), "native-v2"); err == nil {
		t.Fatal("resumed history was accepted after its native directory changed")
	}
}

func TestV2InspectionCacheRetainsMutationsAndUndeliveredResults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Enroll("machine", "token"); err != nil {
		t.Fatal(err)
	}
	fingerprint := strings.Repeat("a", 64)
	for i := 0; i < 260; i++ {
		id := "inspect-" + strconv.Itoa(i)
		store.data.Commands[id] = CommandRecord{Fingerprint: fingerprint, Complete: true, Result: map[string]any{"ok": true}, InspectionAt: int64(i + 1)}
	}
	store.data.Commands["prompt"] = CommandRecord{Fingerprint: fingerprint, Complete: true, Result: map[string]any{"ok": true}}
	store.data.Commands["pending"] = CommandRecord{Fingerprint: fingerprint, InspectionAt: 1}
	if err = store.Queue("/machines/machine/commands/inspect-0/result", map[string]any{"ok": true}); err != nil {
		t.Fatal(err)
	}
	if err = store.Queue("/machines/machine/commands/inspect-1/result", map[string]any{"ok": true}); err != nil {
		t.Fatal(err)
	}
	if err = store.Acknowledge(); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.data.Commands["inspect-0"]; ok {
		t.Fatal("acknowledged expired read-only result was retained")
	}
	for _, id := range []string{"inspect-1", "prompt", "pending"} {
		if _, ok := store.data.Commands[id]; !ok {
			t.Fatalf("evicted required durable record %s", id)
		}
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if len(store.data.Commands) != 259 {
		t.Fatalf("unbounded or missing cache records: %d", len(store.data.Commands))
	}
	if begun, err := store.Begin(Command{ID: "inspect-1", Type: "inspect", MachineID: "machine"}, fingerprint); err != nil || begun {
		t.Fatalf("undelivered inspection lost deduplication: %v %v", begun, err)
	}
	if begun, err := store.Begin(Command{ID: "inspect-0", Type: "inspect", MachineID: "machine"}, fingerprint); err != nil || !begun {
		t.Fatalf("expired read-only inspection could not be refreshed: %v %v", begun, err)
	}
}

func TestV2DiscoveryMergesAndResolvesWithoutExecuting(t *testing.T) {
	root := t.TempDir()
	cfg := Config{ControllerURL: "https://controller.test", Name: "test", Capacity: 1, Roots: []string{root}, Harnesses: []HarnessConfig{{ID: "codex", Name: "Override", Protocol: "codex-app-server", Command: "explicit-codex"}, {ID: "custom", Name: "Custom", Protocol: "acp", Command: "custom-agent"}}}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Harnesses) != 8 || cfg.Harnesses[0].Command != "explicit-codex" || cfg.Harnesses[1].ID != "custom" {
		t.Fatalf("merge overwrote explicit profiles: %+v", cfg.Harnesses)
	}
	cfg.DisableAutoDiscovery = true
	cfg.Harnesses = cfg.Harnesses[:2]
	if err := cfg.Validate(); err != nil || len(cfg.Harnesses) != 2 {
		t.Fatal("disable did not preserve explicit-only mode")
	}
	home := t.TempDir()
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", home)
	} else {
		t.Setenv("HOME", home)
	}
	t.Setenv("PATH", "")
	bin := filepath.Join(home, ".local", "bin")
	if err := os.MkdirAll(bin, 0700); err != nil {
		t.Fatal(err)
	}
	name := "aib-v2-discovery-peer"
	file := name
	if runtime.GOOS == "windows" {
		file += ".cmd"
	}
	expected := filepath.Join(bin, file)
	if err := os.WriteFile(expected, []byte("never execute this installation probe"), 0700); err != nil {
		t.Fatal(err)
	}
	actual, err := resolveExecutable(name, true)
	if err != nil || actual != expected {
		t.Fatalf("bounded installation lookup: %q %v", actual, err)
	}
	if _, err = resolveExecutable(name, false); err == nil {
		t.Fatal("explicit-only lookup scanned installation directories")
	}
	versions := t.TempDir()
	for i := 0; i < 80; i++ {
		if err := os.Mkdir(filepath.Join(versions, "v"+strconv.Itoa(i)), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if len(versionDirectories(versions)) > 32 {
		t.Fatal("unbounded version scan")
	}
}

func TestV2DiscoveryRejectsCurrentDirectoryShadowing(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("PATH", ".")
	name := "aib-shadow"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte("untrusted workspace executable"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveExecutable(name, true); !errors.Is(err, exec.ErrDot) {
		t.Fatalf("current-directory executable was not rejected: %v", err)
	}
}

func TestV2ScopedDirectoryAndInspectionInputBounds(t *testing.T) {
	root := t.TempDir()
	nested := filepath.Join(root, "nested")
	if err := os.Mkdir(nested, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := scopedDirectory([]string{root}, nested, root, "project"); err == nil {
		t.Fatal("project permitted arbitrary subdirectory")
	}
	if _, err := validateNativeDirectory(root, nested, true); err == nil {
		t.Fatal("shared native metadata escaped exact location")
	}
	if _, err := validateNativeDirectory(root, nested, false); err != nil {
		t.Fatal("legacy root containment rejected valid child")
	}
	if _, err := scopedDirectory([]string{root}, root, "", "project"); err == nil {
		t.Fatal("missing trusted binding scope accepted")
	}
	if _, err := decodeInspection(map[string]any{"harnessId": "codex", "cwd": root, "kind": "invented"}); err == nil {
		t.Fatal("invalid inspection kind accepted")
	}
	if _, err := decodeSkillIDs([]string{"same", "same"}); err == nil {
		t.Fatal("duplicate typed references accepted")
	}
	if _, err := boundedInspection(InspectionResult{Kind: "catalog", Warnings: []string{strings.Repeat("x", 100000)}}, nil); err == nil {
		t.Fatal("oversize inspection accepted")
	}
}

func TestV2UnsupportedCatalogIsExplicit(t *testing.T) {
	result, err := inspectNative(nativeContext(t), v2Profile(t, "codex-app-server", "v2-peer-unsupported"), t.TempDir(), InspectionRequest{Kind: "catalog", Limit: 30})
	if err != nil || result.Capabilities.Models || result.Capabilities.Skills || result.Capabilities.NativeSessions || len(result.Warnings) != 3 {
		t.Fatalf("unsupported catalog was fabricated %+v %v", result, err)
	}
}

func TestV2CodexUnsupportedIndexedListDoesNotFallBackToRolloutScan(t *testing.T) {
	ctx := nativeContext(t)
	cwd := t.TempDir()
	profile := v2Profile(t, "codex-app-server", "v2-peer-no-indexed-list")
	catalog, err := inspectNative(ctx, profile, cwd, InspectionRequest{Kind: "catalog", Limit: 30})
	warnings := strings.Join(catalog.Warnings, "\n")
	if err != nil || !catalog.Capabilities.Models || !catalog.Capabilities.Skills || catalog.Capabilities.NativeSessions || catalog.Capabilities.NativeHistory || !strings.Contains(warnings, "useStateDbOnly") || !strings.Contains(warnings, "config/read failed") {
		t.Fatalf("unsupported indexed listing was hidden or retried without its flag: %+v %v", catalog, err)
	}
	if _, err = inspectNative(ctx, profile, cwd, InspectionRequest{Kind: "native_sessions", Limit: 30}); err == nil || !strings.Contains(err.Error(), "useStateDbOnly") {
		t.Fatalf("native listing did not report the missing indexed-list support: %v", err)
	}
	detail, err := inspectNative(ctx, profile, cwd, InspectionRequest{Kind: "native_session", NativeSessionID: "native-v2", Limit: 30})
	if err != nil || detail.NativeSession == nil || len(detail.NativeSession.Messages) != 2 {
		t.Fatalf("indexed-list limitation blocked validated public thread/read: %+v %v", detail, err)
	}
}

func TestV2StateMigrationBacksUpAndRetainsBindings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	v1 := diskState{Version: 1, ControllerURL: "https://controller.test", MachineID: "machine", NodeToken: "node-token", Commands: map[string]CommandRecord{}, Outbox: []Outgoing{}, ActiveSessions: map[string]bool{}, Profiles: map[string]SavedCapabilities{}}
	raw, _ := json.Marshal(v1)
	var old map[string]any
	_ = json.Unmarshal(raw, &old)
	delete(old, "nativeBindings")
	raw, _ = json.Marshal(old)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := protectPrivateFile(path); err != nil {
		t.Fatal(err)
	}
	store, err := OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	backups, _ := filepath.Glob(path + ".v1.*.bak")
	if len(backups) != 1 {
		t.Fatalf("backup missing: %v", backups)
	}
	backup, _ := os.ReadFile(backups[0])
	if string(backup) != string(raw) {
		t.Fatal("v1 backup changed bytes")
	}
	fingerprint := strings.Repeat("a", 64)
	if err = store.SaveNativeBinding(fingerprint, "native", dir, "project-a"); err != nil {
		t.Fatal(err)
	}
	if err = store.SaveNativeBinding(fingerprint, "native", dir, "project-b"); err == nil {
		t.Fatal("native binding reassigned across projects")
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	binding, ok := store.NativeBinding(fingerprint, "native")
	if !ok || binding.ProjectID != "project-a" || store.data.Version != 2 {
		t.Fatal("native ownership lost on restart")
	}
}

func TestV2InspectionDispatchIsDurableAndSessionless(t *testing.T) {
	profile := v2Profile(t, "codex-app-server", "v2-peer-codex")
	cwd := t.TempDir()
	r, err := NewRuntime(Config{ControllerURL: "https://controller.test", Name: "Node", Roots: []string{cwd}, Capacity: 1, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.ctx = context.Background()
	if err = r.store.Enroll("machine", "token"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx = ctx
	defer func() { cancel(); r.wg.Wait(); _ = r.store.Close() }()
	command := Command{ID: "inspect-op", MachineID: "machine", Type: "inspect", Payload: map[string]any{"harnessId": profile.ID, "cwd": cwd, "kind": "catalog"}}
	if err = r.dispatch(command); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		r.store.mu.Lock()
		done := r.store.data.Commands[command.ID].Complete
		r.store.mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("inspection did not complete")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err = r.dispatch(command); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	count := len(r.sessions)
	r.mu.Unlock()
	if count != 0 {
		t.Fatal("inspection consumed session capacity")
	}
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	if !r.store.data.Commands[command.ID].Result["ok"].(bool) || len(r.store.data.Outbox) != 1 || strings.Contains(r.store.data.Outbox[0].Path, "/sessions/") {
		t.Fatal("inspection result lost typed data or manufactured conversation events")
	}
}

func TestV2KnownPiResumeRequiresPersistedScopeAndProject(t *testing.T) {
	profile := v2Profile(t, "pi-rpc", "v2-peer-pi")
	root := t.TempDir()
	r, err := NewRuntime(Config{ControllerURL: "https://controller.test", Name: "Node", Roots: []string{root}, Capacity: 1, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.ctx = context.Background()
	if err = r.store.Enroll("machine", "token"); err != nil {
		t.Fatal(err)
	}
	defer func() { r.shutdown(); _ = r.store.Close() }()
	cwd := r.cfg.Roots[0]
	open := func(id, nativeID, project string) error {
		payload := map[string]any{"harnessId": profile.ID, "cwd": cwd}
		if nativeID != "" {
			payload["resumeSessionId"] = nativeID
		}
		if project != "" {
			payload["projectId"] = project
			payload["scopeCwd"] = cwd
		}
		return r.open(Command{ID: id, SessionID: id, Payload: payload})
	}
	if err = open("first", "", "project-a"); err != nil {
		t.Fatal(err)
	}
	nativeID := filepath.Join(cwd, "native-pi-session.jsonl")
	if err = r.execute(Command{SessionID: "first", Type: "close", Payload: map[string]any{}}); err != nil {
		t.Fatal(err)
	}
	if err = open("second", nativeID, "project-a"); err != nil {
		t.Fatal(err)
	}
	if err = r.execute(Command{SessionID: "second", Type: "close", Payload: map[string]any{}}); err != nil {
		t.Fatal(err)
	}
	if err = open("foreign-project", nativeID, "project-b"); err == nil {
		t.Fatal("known native identity escaped its project")
	}
	if err = open("unknown-file", filepath.Join(os.TempDir(), "unknown-session.jsonl"), ""); err == nil {
		t.Fatal("arbitrary Pi session file was treated as authorization")
	}
}

func TestV2ProjectScopeRejectsAliasesButLegacyRootsRemainUsable(t *testing.T) {
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "target")
	if err = os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(root, "alias")
	if err = os.Symlink(target, alias); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	if _, err = scopedDirectory([]string{root}, alias, alias, "project"); err == nil {
		t.Fatal("shared binding accepted a mutable alias")
	}
	if _, err = scopedDirectory([]string{root}, alias, "", ""); err != nil {
		t.Fatalf("legacy canonical root lookup failed: %v", err)
	}
	if _, err = scopedDirectory([]string{root}, target, target, "project"); err != nil {
		t.Fatal(err)
	}
}

func TestV2MigrationRefusesMismatchedBackupWithoutOverwritingV1(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	state := map[string]any{"version": 1, "controllerUrl": "https://controller.test", "machineId": "", "nodeToken": "", "commands": map[string]any{}, "outbox": []any{}, "activeSessionIds": map[string]any{}, "negotiatedProfiles": map[string]any{}}
	raw, _ := json.Marshal(state)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := protectPrivateFile(path); err != nil {
		t.Fatal(err)
	}
	s, err := OpenStore(path, "https://controller.test")
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	backups, _ := filepath.Glob(path + ".v1.*.bak")
	if len(backups) != 1 {
		t.Fatal("missing backup")
	}
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(backups[0], []byte("mismatched backup"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = OpenStore(path, "https://controller.test"); err == nil {
		t.Fatal("accepted mismatched backup")
	}
	after, _ := os.ReadFile(path)
	if string(after) != string(raw) {
		t.Fatal("failed migration overwrote its source")
	}
}
