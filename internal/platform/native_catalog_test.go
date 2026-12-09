package platform

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func nativeCatalogProfile(t *testing.T, protocol, mode string) HarnessConfig {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return HarnessConfig{ID: "native-catalog", Name: "Native catalog fixture", Protocol: protocol, Command: executable, Args: []string{"-test.run=^TestNativeCatalogPeer$", "--", "native-catalog-peer-" + mode}}
}

// The subprocess is a local public-protocol fixture. It never starts a model;
// the single synthetic turn mode only verifies the outgoing effort field.
func TestNativeCatalogPeer(t *testing.T) {
	mode := os.Args[len(os.Args)-1]
	if !strings.HasPrefix(mode, "native-catalog-peer-") {
		return
	}
	cwd, _ := os.Getwd()
	logPath := filepath.Join(cwd, "catalog-rpc.jsonl")
	send := func(v any) { _ = json.NewEncoder(os.Stdout).Encode(v) }
	model, level, nativeMode := "small", "off", "safe"
	legacyPi := strings.HasSuffix(mode, "legacy-pi")
	rotated := strings.Contains(mode, "rotated")
	preserveEffort := strings.Contains(mode, "preserve")
	resumedEffort := "deeper"
	if preserveEffort {
		resumedEffort = "high"
	}
	if strings.HasSuffix(mode, "known-rotated-resume-pi") {
		model, level = "reasoning", "deep"
	}
	piModels := map[string]map[string]any{
		"small":     {"provider": "fixture", "id": "small", "reasoning": false},
		"reasoning": {"provider": "fixture", "id": "reasoning", "reasoning": true},
	}
	if legacyPi {
		model, level = "kimi-k3.1-pro", "high"
		piModels[model] = map[string]any{"provider": "kougami", "id": model, "reasoning": true, "thinkingLevelMap": map[string]any{
			"low": "low", "high": "high", "max": "max", "off": nil, "minimal": nil, "medium": nil, "xhigh": nil,
		}}
		piModels["medium-default"] = map[string]any{"provider": "fixture", "id": "medium-default", "reasoning": true, "thinkingLevelMap": map[string]any{"low": "low", "high": ""}}
		piModels["first-default"] = map[string]any{"provider": "fixture", "id": "first-default", "reasoning": true, "thinkingLevelMap": map[string]any{
			"off": nil, "minimal": nil, "medium": nil, "high": nil, "low": "low", "xhigh": "xhigh", "max": "max",
			"zeta": "custom", "alpha": "custom", "invalid\n": "custom", "empty": "", "numeric": 1,
		}}
	}
	blockRestore := false
	promptCount := 0
	var resumedFile string
	settings := func() map[string]any {
		levels := []any{map[string]any{"value": "off", "name": "Off"}}
		if model == "reasoning" {
			levels = []any{map[string]any{"value": "deep", "name": "Deep"}, map[string]any{"value": "deeper", "name": "Deeper"}}
			if preserveEffort {
				levels = append(levels, map[string]any{"value": "off"}, map[string]any{"value": "high"}, map[string]any{"value": "ultra"})
			}
		}
		return map[string]any{"configOptions": []any{
			map[string]any{"id": "model", "name": "Model", "category": "model", "type": "select", "currentValue": model, "options": []any{map[string]any{"group": "Fixture", "options": []any{map[string]any{"value": "small", "name": "Small"}, map[string]any{"value": "reasoning", "name": "Reasoning"}}}}},
			map[string]any{"id": "thought_level", "name": "Thinking", "category": "thought_level", "type": "select", "currentValue": level, "options": levels},
			map[string]any{"id": "mode", "name": "Mode", "category": "mode", "type": "select", "currentValue": nativeMode, "options": []any{map[string]any{"value": "safe", "name": "Safe"}, map[string]any{"value": "fast", "name": "Fast"}}},
		}}
	}
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 65536), 1<<20)
	for scanner.Scan() {
		var req map[string]any
		if json.Unmarshal(scanner.Bytes(), &req) != nil {
			os.Exit(2)
		}
		method := stringValue(req, "method")
		if method == "" {
			method = stringValue(req, "type")
		}
		file, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err == nil {
			logged := map[string]any{}
			for k, v := range req {
				logged[k] = v
			}
			logged["fixturePid"] = os.Getpid()
			_ = json.NewEncoder(file).Encode(logged)
			_ = file.Close()
		}
		params := objectValue(req, "params")
		data := map[string]any{}
		if strings.HasSuffix(mode, "pi") {
			switch method {
			case "new_session":
			case "switch_session":
				resumedFile = stringValue(req, "sessionPath")
				model, level = "reasoning", resumedEffort
			case "get_available_models":
				models := []any{}
				if !legacyPi {
					for i := 0; i < 125; i++ {
						models = append(models, map[string]any{"provider": "fixture", "id": fmt.Sprintf("m%d", i), "name": fmt.Sprintf("Model %d", i)})
					}
				}
				for _, entry := range piModels {
					models = append(models, entry)
				}
				data["models"] = models
			case "set_model":
				model = stringValue(req, "modelId")
				if model == "reasoning" {
					if !rotated {
						level = "deep"
					}
				} else {
					level = "off"
				}
				data = piModels[model]
			case "get_state":
				data = map[string]any{"model": piModels[model], "thinkingLevel": level, "sessionId": "fixture-pi", "sessionFile": resumedFile}
			case "get_available_thinking_levels":
				if legacyPi {
					send(map[string]any{"type": "response", "command": method, "success": false, "error": "Unknown command: " + method})
					continue
				}
				if model == "reasoning" {
					levels := []any{"deep", "deeper"}
					if preserveEffort {
						levels = append(levels, "off", "high", "ultra")
					}
					data["levels"] = levels
				} else {
					data["levels"] = []any{"off"}
				}
			case "set_thinking_level":
				if rotated && stringValue(req, "level") == "deeper" || preserveEffort && stringValue(req, "level") == "ultra" {
					send(map[string]any{"type": "response", "id": req["id"], "command": method, "success": false,
						"errorCode": "unsupported_reasoning_effort", "error": "Thinking level is not supported"})
					continue
				}
				if _, err := os.Stat(filepath.Join(cwd, "reject-thinking")); err == nil && stringValue(req, "level") == "deeper" {
					send(map[string]any{"type": "response", "id": req["id"], "command": method, "success": false, "error": "fixture rejected requested thinking"})
					continue
				}
				level = stringValue(req, "level")
			case "get_commands":
				data["commands"] = []any{}
				if legacyPi {
					data["commands"] = []any{map[string]any{"name": "example"}}
				}
			case "prompt":
				if !strings.Contains(mode, "retry-pi") {
					os.Exit(91)
				}
				promptCount++
				result := map[string]any{"type": "agent_end"}
				if promptCount == 1 {
					result["message"] = map[string]any{"role": "assistant", "stopReason": "error", "code": "model_unavailable", "errorMessage": "model is not available for this account"}
				} else if model != "small" {
					os.Exit(91)
				}
				send(result)
			default:
				os.Exit(92)
			}
			send(map[string]any{"type": "response", "id": req["id"], "command": method, "success": true, "data": data})
			continue
		}
		if _, err := os.Stat(filepath.Join(cwd, "fail-catalog")); err == nil && method == "initialize" {
			send(map[string]any{"jsonrpc": "2.0", "id": req["id"], "error": map[string]any{"code": -32000, "message": "fixture metadata unavailable"}})
			continue
		}
		switch method {
		case "initialize":
			if _, err := os.Stat(filepath.Join(cwd, "hang-catalog")); err == nil {
				continue
			}
			data = map[string]any{"protocolVersion": 1, "agentInfo": map[string]any{"name": "Antigravity ACP Server"}, "agentCapabilities": map[string]any{"sessionCapabilities": map[string]any{"close": map[string]any{}}}}
			if strings.Contains(mode, "resume-acp") {
				objectValue(data, "agentCapabilities")["loadSession"] = true
			}
		case "initialized":
			continue
		case "config/read":
			includeLayers, ok := params["includeLayers"].(bool)
			if !ok || includeLayers || stringValue(params, "cwd") != cwd {
				os.Exit(97)
			}
			var effectiveModel any = "m0"
			switch {
			case strings.HasSuffix(mode, "codex-default-configured"):
				effectiveModel = "m123"
			case strings.HasSuffix(mode, "codex-default-unavailable"):
				effectiveModel = "configured-not-listed"
			case strings.HasSuffix(mode, "codex-default-unconfigured"),
				strings.HasSuffix(mode, "codex-default-no-recommendation"),
				strings.HasSuffix(mode, "codex-default-multiple-recommendations"):
				effectiveModel = nil
			case strings.HasSuffix(mode, "codex-default-empty"):
				effectiveModel = ""
			case strings.HasSuffix(mode, "codex-default-invalid-model"):
				effectiveModel = []any{"invalid"}
			case strings.HasSuffix(mode, "codex-default-invalid-identity"):
				effectiveModel = "invalid\nmodel"
			case strings.HasSuffix(mode, "codex-default-invalid-config"):
				data["config"] = []any{}
			case strings.HasSuffix(mode, "codex-default-read-error"):
				send(map[string]any{"id": req["id"], "error": map[string]any{"code": -32601, "message": "fixture-private-config-detail"}})
				continue
			}
			if _, exists := data["config"]; !exists {
				data["config"] = map[string]any{"model": effectiveModel}
			}
		case "model/list":
			if strings.HasSuffix(mode, "retry-codex-interrupt") && promptCount == 1 {
				_ = os.WriteFile(filepath.Join(cwd, "retry-preparing"), nil, 0600)
				for {
					if _, err := os.Stat(filepath.Join(cwd, "release-retry")); err == nil {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			if !boolValue(params, "includeHidden") {
				os.Exit(93)
			}
			start, end := 0, 100
			if stringValue(params, "cursor") != "" {
				start, end = 100, 125
			}
			models := []any{}
			for i := start; i < end; i++ {
				effort := "native-deep"
				if strings.Contains(mode, "codex-default-") {
					effort = "recommended-effort"
					if i == 123 {
						effort = "configured-effort"
					}
				}
				isDefault := i == 0 && !strings.HasSuffix(mode, "codex-default-no-recommendation") ||
					i == 123 && strings.HasSuffix(mode, "codex-default-multiple-recommendations")
				entry := map[string]any{"model": fmt.Sprintf("m%d", i), "displayName": fmt.Sprintf("Model %d", i), "hidden": i == 123, "isDefault": isDefault}
				if i != 124 {
					entry["supportedReasoningEfforts"] = []any{map[string]any{"reasoningEffort": effort, "description": "Fixture only"}}
					entry["defaultReasoningEffort"] = effort
				}
				models = append(models, entry)
			}
			data["data"] = models
			if start == 0 || strings.HasSuffix(mode, "loop") {
				data["nextCursor"] = "second"
			}
		case "skills/list":
			data["data"] = []any{}
		case "thread/list":
			data["data"] = []any{}
		case "thread/start":
			model = stringValue(params, "model")
			if model == "" {
				model = "m0"
				if strings.HasSuffix(mode, "codex-default-configured") {
					model = "m123"
				}
			}
			data = map[string]any{"thread": map[string]any{"id": "fixture-thread", "cwd": cwd}, "model": model}
			if effort := stringValue(objectValue(params, "config"), "model_reasoning_effort"); effort != "" && !strings.HasSuffix(mode, "codex-open-no-effort-confirmation") {
				data["reasoningEffort"] = effort
			}
		case "session/new":
			if strings.HasSuffix(mode, "acp-no-models") {
				data = map[string]any{"sessionId": "metadata-only-no-models"}
				break
			}
			data = settings()
			data["sessionId"] = "metadata-only"
			if _, err := os.Stat(filepath.Join(cwd, "pause-catalog")); err == nil {
				_ = os.WriteFile(filepath.Join(cwd, "catalog-settings-read"), []byte("fixture"), 0600)
				for {
					if _, err := os.Stat(filepath.Join(cwd, "release-catalog")); err == nil {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		case "session/set_config_option":
			if stringValue(params, "configId") == "model" {
				if blockRestore && stringValue(params, "value") == "small" {
					send(map[string]any{"jsonrpc": "2.0", "id": req["id"], "error": map[string]any{"code": -32000, "message": "fixture blocked restore"}})
					continue
				}
				model = stringValue(params, "value")
				if model == "reasoning" {
					if !rotated {
						level = "deep"
					}
				} else {
					level = "off"
				}
			} else if stringValue(params, "configId") == "mode" {
				if stringValue(params, "value") == "fast" {
					if _, err := os.Stat(filepath.Join(cwd, "reject-restore")); err == nil {
						blockRestore = true
					}
					send(map[string]any{"jsonrpc": "2.0", "id": req["id"], "error": map[string]any{"code": -32000, "message": "fixture rejected mode"}})
					continue
				}
				nativeMode = stringValue(params, "value")
			} else {
				if rotated && stringValue(params, "value") == "deeper" || preserveEffort && stringValue(params, "value") == "ultra" {
					send(map[string]any{"jsonrpc": "2.0", "id": req["id"], "error": map[string]any{
						"code": -32000, "message": "Thinking level is not supported", "data": map[string]any{"code": "unsupported_reasoning_effort"}}})
					continue
				}
				level = stringValue(params, "value")
			}
			data = settings()
		case "session/load":
			if !strings.Contains(mode, "resume-acp") {
				os.Exit(92)
			}
			model, level = "reasoning", resumedEffort
			data = settings()
		case "session/close":
		case "turn/start":
			if strings.Contains(mode, "retry-codex") {
				promptCount++
				id := fmt.Sprintf("fixture-turn-%d", promptCount)
				data = map[string]any{"turn": map[string]any{"id": id}}
				if promptCount == 1 {
					if strings.Contains(mode, "with-progress") {
						send(map[string]any{"method": "item/agentMessage/delta", "params": map[string]any{"delta": "prior output"}})
					}
					send(map[string]any{"method": "turn/completed", "params": map[string]any{"turn": map[string]any{
						"id": id, "status": "failed", "error": map[string]any{"code": "model_unavailable", "message": "model is not available for this account"},
					}}})
				} else {
					if stringValue(params, "model") != "m0" || stringValue(params, "effort") != "native-deep" {
						os.Exit(91)
					}
					if strings.HasSuffix(mode, "retry-codex-confirmed") {
						data["reasoningEffort"] = "actual-effort"
					}
					send(map[string]any{"method": "turn/completed", "params": map[string]any{"turn": map[string]any{"id": id, "status": "completed"}}})
				}
				break
			}
			if !strings.HasSuffix(mode, "codex-turn") || stringValue(params, "effort") != "native-deep" {
				os.Exit(96)
			}
			data = map[string]any{"turn": map[string]any{"id": "fixture-turn"}}
			send(map[string]any{"method": "turn/completed", "params": map[string]any{"turn": map[string]any{"id": "fixture-turn", "status": "completed"}}})
		case "session/prompt":
			if strings.Contains(mode, "retry-acp") {
				promptCount++
				if promptCount == 1 {
					send(map[string]any{"jsonrpc": "2.0", "id": req["id"], "error": map[string]any{"code": -32000, "message": "model is not available for this account", "data": map[string]any{"code": "model_unavailable"}}})
					continue
				}
				if model != "small" {
					os.Exit(91)
				}
			} else if !strings.HasSuffix(mode, "acp-fallback") {
				os.Exit(94)
			}
			update := settings()
			update["sessionUpdate"] = "config_option_update"
			for i := 0; i < 2; i++ {
				send(map[string]any{"method": "session/update", "params": map[string]any{"sessionId": "metadata-only", "update": update}})
			}
			data["stopReason"] = "end_turn"
		default:
			os.Exit(95)
		}
		send(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": data})
	}
	os.Exit(0)
}

func catalogCalls(t *testing.T, cwd string) []map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(cwd, "catalog-rpc.jsonl"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		last := strings.LastIndexByte(string(raw), '\n')
		if last < 0 {
			return nil
		}
		raw = raw[:last+1]
	}
	if len(raw) == 0 {
		return nil
	}
	var calls []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var call map[string]any
		if json.Unmarshal([]byte(line), &call) != nil {
			t.Fatal("invalid rpc log")
		}
		calls = append(calls, call)
	}
	return calls
}

func TestNativeCatalogCodexPaginationAndHidden(t *testing.T) {
	cwd := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := inspectCodex(ctx, nativeCatalogProfile(t, "codex-app-server", "codex"), cwd, InspectionRequest{Kind: "catalog", ModelID: "m123"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Models) != 125 || !result.Models[123].Hidden {
		t.Fatalf("catalog incomplete: %d", len(result.Models))
	}
	if result.Catalog.ModelID != "m123" || result.ConfigOptions[0].Options[0].Value != "native-deep" {
		t.Fatal("native per-model reasoning metadata missing")
	}
	wantModes := []NativeConfigValue{
		{Value: "read_only", Name: "只读", Description: "只读沙箱，仅查看与分析代码，不修改文件"},
		{Value: "workspace_write", Name: "请求批准", Description: "工作区可写，编辑外部文件或敏感命令时请求批准"},
		{Value: "full_access", Name: "完全访问", Description: "完全访问权限，可不受限制访问文件与网络且无需审批"},
	}
	checkPermission := func(options []NativeConfigOption) {
		t.Helper()
		idx := slices.IndexFunc(options, func(option NativeConfigOption) bool { return option.ID == "permission_mode" })
		if idx == -1 {
			t.Fatalf("permission mode missing: %#v", options)
		}
		mode := options[idx]
		if mode.Name != "权限模式" || mode.Category != "mode" || mode.Type != "select" || mode.CurrentValue != "workspace_write" || !slices.Equal(mode.Options, wantModes) {
			t.Fatalf("unexpected permission mode: %#v", mode)
		}
	}
	checkPermission(result.ConfigOptions)
	for _, model := range result.Models {
		checkPermission(model.ConfigOptions)
	}
	if options := result.Models[124].ConfigOptions; len(options) != 1 || options[0].ID != "permission_mode" {
		t.Fatalf("unexpected options without reasoning: %#v", options)
	}
	pages := 0
	for _, call := range catalogCalls(t, cwd) {
		if stringValue(call, "method") == "model/list" {
			pages++
		}
	}
	if pages != 2 {
		t.Fatalf("expected 2 pages, got %d", pages)
	}
}

func TestNativeCatalogRejectsRepeatedCursor(t *testing.T) {
	cwd := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wire, _, err := startInspectionWire(ctx, nativeCatalogProfile(t, "codex-app-server", "loop"), cwd, false)
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	models, err := readCodexModels(ctx, wire)
	if err == nil || len(models) != 0 || !strings.Contains(err.Error(), "no partial") {
		t.Fatalf("unsafe partial pagination: %v %d", err, len(models))
	}
}

func TestNativeCatalogPiCompleteAndModelSpecific(t *testing.T) {
	cwd := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := inspectPi(ctx, nativeCatalogProfile(t, "pi-rpc", "pi"), cwd, InspectionRequest{Kind: "catalog", ModelID: "fixture/reasoning"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Models) != 127 || result.Catalog.ModelID != "fixture/reasoning" {
		t.Fatalf("incomplete catalog %d %#v", len(result.Models), result.Catalog)
	}
	if len(result.ConfigOptions) != 1 || len(result.ConfigOptions[0].Options) != 2 || result.ConfigOptions[0].Options[1].Value != "deeper" {
		t.Fatal("did not use native model-specific levels")
	}
	for _, m := range result.Models {
		if m.ID == "fixture/reasoning" {
			if len(m.ConfigOptions) != 1 || !slices.Equal(m.ConfigOptions[0].Options, result.ConfigOptions[0].Options) {
				t.Fatalf("active model did not use native levels: %#v", m.ConfigOptions)
			}
		} else if len(m.ConfigOptions) > 0 {
			t.Fatal("another model inherited reasoning choices")
		}
	}
}

func TestNativeCatalogPiWithoutThinkingLevelRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	adapter, err := NewPi(nativeCatalogProfile(t, "pi-rpc", "legacy-pi"), t.TempDir(), func(string, string, map[string]any) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	p := adapter.(*Pi)
	if _, _, err := p.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	result, err := p.Catalog(ctx)
	if err != nil || ctx.Err() != nil || result.Catalog == nil || result.Catalog.ModelID != "kougami/kimi-k3.1-pro" {
		t.Fatalf("catalog did not recover from the ID-less response: metadata=%#v warnings=%v error=%v context=%v", result.Catalog, result.Warnings, err, ctx.Err())
	}
	if !result.Capabilities.Commands || len(result.Tokens) != 1 || result.Tokens[0].InsertText != "/example" {
		t.Fatalf("get_commands did not load: %#v", result.Tokens)
	}
	checkOptions := func(options []NativeConfigOption, current string, levels ...string) {
		t.Helper()
		if len(levels) == 0 {
			if len(options) != 0 {
				t.Fatalf("unexpected thinking options: %#v", options)
			}
			return
		}
		var want []NativeConfigValue
		for _, level := range levels {
			want = append(want, NativeConfigValue{Value: level, Name: level})
		}
		if len(options) != 1 || options[0].ID != "thinking_level" || options[0].CurrentValue != current || !slices.Equal(options[0].Options, want) {
			t.Fatalf("thinking options = %#v, want current %q and levels %v", options, current, levels)
		}
	}
	checkOptions(result.ConfigOptions, "high", "low", "high", "max")
	if len(result.Models) != 5 {
		t.Fatalf("unexpected model catalog: %#v", result.Models)
	}
	for _, model := range result.Models {
		switch model.ID {
		case "kougami/kimi-k3.1-pro":
			checkOptions(model.ConfigOptions, "high", "low", "high", "max")
		case "fixture/reasoning", "fixture/medium-default", "fixture/first-default", "fixture/small":
			if model.ConfigOptions != nil {
				t.Fatalf("unobserved Pi settings must be absent: %#v", model)
			}
		default:
			t.Fatalf("unexpected model %q", model.ID)
		}
	}
	if err := p.selectConfig(ctx, map[string]string{"thinking_level": "max"}); err != nil {
		t.Fatalf("set_thinking_level with discovery fallback: %v", err)
	}
	if err := p.selectModel(ctx, "fixture/reasoning"); err != nil {
		t.Fatal(err)
	}
	options, _, err := p.nativeConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkOptions(options, "deep", "off", "minimal", "low", "medium", "high", "deep")
	if err := p.selectModel(ctx, "fixture/small"); err != nil {
		t.Fatal(err)
	}
	options, _, err = p.nativeConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkOptions(options, "")
}

func TestPiRPCResponseMatching(t *testing.T) {
	for _, tt := range []struct {
		name, id, command string
		pending           []string
		success           bool
		want              int
	}{
		{"unique command", "", "levels", []string{"state", "levels"}, false, 1},
		{"ambiguous command", "", "levels", []string{"levels", "levels"}, false, -1},
		{"sole pending", "", "", []string{"levels"}, false, 0},
		{"multiple pending without command", "", "", []string{"state", "levels"}, false, -1},
		{"different command", "", "commands", []string{"levels"}, false, -1},
		{"unknown ID", "unknown", "levels", []string{"levels"}, false, -1},
		{"success without ID", "", "levels", []string{"levels"}, true, -1},
		{"ID takes precedence", "0", "levels", []string{"state", "levels"}, false, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := &Pi{pending: map[string]piPending{}, emit: func(string, string, map[string]any) error { return nil }}
			for i, command := range tt.pending {
				p.pending[fmt.Sprint(i)] = piPending{command: command, ch: make(chan piResponse, 1)}
			}
			p.onMessage(map[string]any{"type": "response", "id": tt.id, "command": tt.command, "success": tt.success, "error": "fixture error"})
			for i := range tt.pending {
				select {
				case response := <-p.pending[fmt.Sprint(i)].ch:
					if i != tt.want || response.err == nil || response.err.Error() != fmt.Sprintf("Pi %s: fixture error", tt.command) {
						t.Fatalf("unexpected response on request %d: %#v", i, response)
					}
				default:
					if i == tt.want {
						t.Fatalf("request %d did not receive the response", i)
					}
				}
			}
		})
	}
}

func TestNativeCatalogACPCacheForceAndLastGood(t *testing.T) {
	cwd := t.TempDir()
	profile := nativeCatalogProfile(t, "acp", "acp")
	r := &Runtime{sessions: map[string]*ownedSession{}}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	request := InspectionRequest{Kind: "catalog"}
	result, err := r.catalogInspection(ctx, profile, cwd, request)
	if err != nil || result.Catalog.State != "unloaded" || len(catalogCalls(t, cwd)) != 0 {
		t.Fatal("cold cache started a native process")
	}
	request.ForceRefresh = true
	result, err = r.catalogInspection(ctx, profile, cwd, request)
	if err != nil {
		t.Fatal(err)
	}
	if result.Catalog.State != "ready" || result.Catalog.ModelID != "small" || result.HarnessKey != "acp:antigravity" {
		t.Fatalf("refresh failed: %#v", result)
	}
	if len(result.Models) != 2 || len(result.ConfigOptions) != 3 {
		t.Fatal("grouped native choices missing")
	}
	calls := catalogCalls(t, cwd)
	closed := false
	for _, call := range calls {
		if stringValue(call, "method") == "session/close" {
			closed = true
		}
	}
	if !closed {
		t.Fatal("native catalog session was not publicly closed")
	}
	request.ForceRefresh = false
	_, _ = r.catalogInspection(ctx, profile, cwd, request)
	if len(catalogCalls(t, cwd)) != len(calls) {
		t.Fatal("cached lookup reinitialized native process")
	}
	request.ModelID = "reasoning"
	result, err = r.catalogInspection(ctx, profile, cwd, request)
	if err != nil || result.Catalog.State != "unloaded" || len(result.ConfigOptions) > 0 || len(result.Models) != 2 {
		t.Fatal("uncached model inherited another model settings")
	}
	request.ForceRefresh = true
	result, err = r.catalogInspection(ctx, profile, cwd, request)
	if err != nil || result.ConfigOptions[1].Options[0].Value != "deep" {
		t.Fatalf("model-specific refresh failed: %v %#v", err, result)
	}
	fetched := result.Catalog.FetchedAt
	if err = os.WriteFile(filepath.Join(cwd, "fail-catalog"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	result, err = r.catalogInspection(ctx, profile, cwd, request)
	if err != nil || result.Catalog.State != "stale" || result.Catalog.FetchedAt != fetched || result.Catalog.Error == "" || len(result.Models) != 2 {
		t.Fatalf("last-good lost: %v %#v", err, result.Catalog)
	}
	if err = os.Remove(filepath.Join(cwd, "fail-catalog")); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(cwd, "hang-catalog"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	shortCtx, shortCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	result, err = r.catalogInspection(shortCtx, profile, cwd, request)
	shortCancel()
	if err != nil || result.Catalog.State != "stale" || result.Catalog.FetchedAt != fetched || !strings.Contains(result.Catalog.Error, "budget") {
		t.Fatalf("timeout discarded last-good: %v %#v", err, result.Catalog)
	}
	request.ProjectID = "other-project"
	request.ForceRefresh = false
	result, err = r.catalogInspection(ctx, profile, cwd, request)
	if err != nil || result.Catalog.State != "unloaded" || len(result.Models) != 0 {
		t.Fatal("cache leaked across project identity")
	}
}

func TestNativeCatalogConfigurationValidation(t *testing.T) {
	for _, payload := range []map[string]any{
		{"harnessId": "fixture", "kind": "native_sessions", "forceRefresh": false},
		{"harnessId": "fixture", "kind": "catalog", "forceRefresh": nil},
		{"harnessId": "fixture", "kind": "catalog", "modelId": nil},
	} {
		if _, err := decodeInspection(payload); err == nil {
			t.Fatal("accepted an invalid catalog field boundary")
		}
	}
	if _, err := decodeConfigOptions(map[string]any{"thought_level": true}); err == nil {
		t.Fatal("accepted non-string option")
	}
	options := []NativeConfigOption{{ID: "thought_level", Type: "select", Options: []NativeConfigValue{{Value: "deep"}}}}
	if err := validateConfigSelection(options, map[string]string{"thought_level": "high"}); err == nil {
		t.Fatal("guessed common effort")
	}
	if err := validateConfigSelection(options, map[string]string{"thought_level": "deep"}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ command, key string }{{"agy.exe", "acp:antigravity"}, {"claude-agent-acp", "acp:claude"}, {"custom-wrapper", ""}} {
		if key := canonicalHarnessKey(HarnessConfig{Protocol: "acp", Command: test.command}, ""); key != test.key {
			t.Fatalf("vendor scope collision %s => %s", test.command, key)
		}
	}
}

func TestNativeCatalogRefreshDoesNotChangeActiveSession(t *testing.T) {
	cwd := t.TempDir()
	profile := nativeCatalogProfile(t, "acp", "acp")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	adapter, _ := NewACP(profile, cwd, func(string, string, map[string]any) error { return nil })
	a := adapter.(*ACP)
	defer a.Close()
	if _, _, err := a.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	oldCalls := catalogCalls(t, cwd)
	if len(oldCalls) == 0 {
		t.Fatal("active fixture not initialized")
	}
	activePID := oldCalls[0]["fixturePid"]
	r := &Runtime{sessions: map[string]*ownedSession{"active": {adapter: a, ready: true, harnessID: profile.ID, cwd: cwd}}}
	r.sessions["active"].catalogSnapshot = r.catalogSnapshot(profile)
	result, err := r.catalogInspection(ctx, profile, cwd, InspectionRequest{Kind: "catalog", ModelID: "reasoning"})
	if err != nil || result.Catalog.State != "unloaded" || len(catalogCalls(t, cwd)) != len(oldCalls) {
		t.Fatal("ordinary lookup mutated active native session")
	}
	result, err = r.catalogInspection(ctx, profile, cwd, InspectionRequest{Kind: "catalog", ModelID: "reasoning", ForceRefresh: true})
	if err != nil || result.Catalog.ModelID != "reasoning" {
		t.Fatalf("temporary refresh failed: %v", err)
	}
	current, _ := a.Catalog(ctx)
	if current.Catalog.ModelID != "small" || configCurrentValues(current.ConfigOptions)["thought_level"] != "off" {
		t.Fatal("refresh changed active model/settings")
	}
	sawTemporarySetter := false
	for _, call := range catalogCalls(t, cwd) {
		if stringValue(call, "method") == "session/set_config_option" {
			if call["fixturePid"] == activePID {
				t.Fatal("refresh sent a setter to the active adapter")
			}
			sawTemporarySetter = true
		}
	}
	if !sawTemporarySetter {
		t.Fatal("fixture did not exercise model-specific temporary refresh")
	}
	// A previously unopened cache must not relabel an old active adapter's
	// in-memory metadata as freshly loaded after its global files changed.
	r.mu.Lock()
	r.catalogs = nil
	r.mu.Unlock()
	r.staleResourceCatalogs(profile)
	result, err = r.catalogInspection(ctx, profile, cwd, InspectionRequest{Kind: "catalog"})
	if err != nil || result.Catalog.State != "stale" {
		t.Fatal("old active metadata bypassed post-sync freshness")
	}
}

func TestNativeCatalogInFlightRefreshCannotUndoResourceInvalidation(t *testing.T) {
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "pause-catalog"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	profile := nativeCatalogProfile(t, "acp", "acp")
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	r := &Runtime{sessions: map[string]*ownedSession{}}
	type outcome struct {
		result InspectionResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := r.catalogInspection(ctx, profile, cwd, InspectionRequest{Kind: "catalog", ForceRefresh: true})
		done <- outcome{result, err}
	}()
	deadline := time.Now().Add(5 * time.Second)
	ready := filepath.Join(cwd, "catalog-settings-read")
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("native catalog did not reach the asynchronous gate")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// A separate direct profile changed this vendor's user files while a custom
	// wrapper's metadata response was in flight. Identity arrives in initialize.
	r.staleResourceCatalogs(HarnessConfig{ID: "direct-agy", Protocol: "acp", Command: "agy"})
	if err := os.WriteFile(filepath.Join(cwd, "release-catalog"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case value := <-done:
		if value.err != nil || value.result.Catalog.State != "stale" || len(value.result.Models) != 2 {
			t.Fatalf("in-flight result overwrote invalidation: %v %#v", value.err, value.result.Catalog)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, model := range []string{"", "small"} {
		cached, ok := r.cachedCatalog(catalogKey(profile, cwd, "", model))
		if !ok || cached.Catalog.State != "stale" {
			t.Fatal("cache alias bypassed the resource generation")
		}
	}
	calls := len(catalogCalls(t, cwd))
	cached, err := r.catalogInspection(ctx, profile, cwd, InspectionRequest{Kind: "catalog"})
	if err != nil || cached.Catalog.State != "stale" || len(catalogCalls(t, cwd)) != calls {
		t.Fatal("resource invalidation automatically restarted a native probe")
	}
}

func TestNativeCatalogCancellationCleansOwnedProcess(t *testing.T) {
	cwd := t.TempDir()
	canonical, err := canonicalDirectory(cwd)
	if err != nil {
		t.Fatal(err)
	}
	cwd = canonical
	if err := os.WriteFile(filepath.Join(cwd, "hang-catalog"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	profile := nativeCatalogProfile(t, "acp", "acp")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &Runtime{cfg: Config{Roots: []string{cwd}, Harnesses: []HarnessConfig{profile}}, ctx: ctx, sessions: map[string]*ownedSession{}}
	done := make(chan error, 1)
	go func() {
		_, err := r.inspection(Command{ID: "catalog-original", Payload: map[string]any{"harnessId": profile.ID, "cwd": cwd, "kind": "catalog", "forceRefresh": true}})
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for len(catalogCalls(t, cwd)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(catalogCalls(t, cwd)) == 0 {
		select {
		case err := <-done:
			t.Fatalf("inspection failed before initialize: %v", err)
		default:
		}
		t.Fatal("native process did not initialize")
	}
	if err := r.cancelInspection(Command{ID: "cancel-id", Payload: map[string]any{"inspectionId": "catalog-original"}}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel lost: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not clean up bounded native process")
	}
	r.mu.Lock()
	remaining := len(r.inspectionCancels)
	r.mu.Unlock()
	if remaining != 0 {
		t.Fatal("cancel registration leaked")
	}
}

func TestNativeCatalogColdFailureCarriesWarningAndNoModelReason(t *testing.T) {
	t.Run("timeout-and-startup-error", func(t *testing.T) {
		cwd := t.TempDir()
		profile := nativeCatalogProfile(t, "acp", "acp")
		r := &Runtime{sessions: map[string]*ownedSession{}}
		if err := os.WriteFile(filepath.Join(cwd, "hang-catalog"), []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		shortCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		result, err := r.catalogInspection(shortCtx, profile, cwd, InspectionRequest{Kind: "catalog", ForceRefresh: true})
		cancel()
		if err != nil {
			t.Fatalf("cold timeout returned command error instead of unloaded catalog: %v", err)
		}
		if result.Catalog == nil || result.Catalog.State != "unloaded" || !strings.Contains(result.Catalog.Error, "budget") {
			t.Fatalf("unexpected cold timeout metadata: %#v", result.Catalog)
		}
		if len(result.Warnings) == 0 || result.Warnings[0] != result.Catalog.Error {
			t.Fatalf("cold catalog failure omitted explicit warning required by Controller contract: %#v", result.Warnings)
		}
	})
	t.Run("acp-no-models", func(t *testing.T) {
		cwd := t.TempDir()
		profile := nativeCatalogProfile(t, "acp", "acp-no-models")
		r := &Runtime{sessions: map[string]*ownedSession{}}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result, err := r.catalogInspection(ctx, profile, cwd, InspectionRequest{Kind: "catalog", ForceRefresh: true})
		if err != nil {
			t.Fatalf("no-model ACP refresh failed with command error: %v", err)
		}
		if result.Catalog == nil || result.Catalog.State != "unloaded" || !strings.Contains(result.Catalog.Error, "did not advertise model choices") {
			t.Fatalf("no-model ACP reason was lost: %#v", result.Catalog)
		}
		if len(result.Warnings) == 0 || !strings.Contains(result.Warnings[0], "did not advertise model choices") {
			t.Fatalf("no-model ACP cold result omitted explicit warning: %#v", result.Warnings)
		}
	})
}

// Mirrors Controller's strict validateInspection + idempotent ACK contract in
// an isolated httptest server so cold-cache catalog ACKs cannot regress into
// HTTP 400 permanent outbox failures.
func newStrictCatalogControllerFixture(t *testing.T) (*httptest.Server, *sync.Mutex, map[string]InspectionResult, map[string]string) {
	t.Helper()
	var mu sync.Mutex
	accepted := map[string]InspectionResult{}
	hashes := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/api/v1/machines/machine_1/commands/") || !strings.HasSuffix(r.URL.Path, "/result") {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "NOT_FOUND", "message": "unknown route"}})
			return
		}
		cmdID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/machines/machine_1/commands/"), "/result")
		var input struct {
			OK    *bool             `json:"ok"`
			Error string            `json:"error,omitempty"`
			Data  *InspectionResult `json:"data,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input.OK == nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "INVALID_REQUEST", "message": "invalid body"}})
			return
		}
		if input.Data != nil {
			d := input.Data
			if d.Kind != "catalog" {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "INVALID_REQUEST", "message": "invalid inspection result kind"}})
				return
			}
			if !hasInspectionCapability(d.Capabilities) && len(d.Warnings) == 0 {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "INVALID_REQUEST", "message": "unsupported inspection requires an explicit warning"}})
				return
			}
			raw, _ := json.Marshal(d)
			sum := sha256.Sum256(raw)
			digest := hex.EncodeToString(sum[:])
			mu.Lock()
			if prev, exists := hashes[cmdID]; exists && prev != digest {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "CONFLICT", "message": "This command already has a different result."}})
				return
			}
			hashes[cmdID] = digest
			accepted[cmdID] = *d
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	t.Cleanup(server.Close)
	return server, &mu, accepted, hashes
}

func TestNativeCatalogColdFailureControllerACKContractAndLegacyOutboxCompat(t *testing.T) {
	server, mu, accepted, _ := newStrictCatalogControllerFixture(t)
	cwd, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	failProfile := nativeCatalogProfile(t, "acp", "acp")
	failProfile.ID = "acp-fail"
	failProfile.StartupTimeoutSeconds = 1
	noModelProfile := nativeCatalogProfile(t, "acp", "acp-no-models")
	noModelProfile.ID = "acp-no-models"

	statePath := filepath.Join(t.TempDir(), "node-state.json")
	cfg := Config{
		ControllerURL:        server.URL,
		AllowInsecureHTTP:    true,
		Name:                 "Contract Node",
		Roots:                []string{cwd},
		Capacity:             2,
		Harnesses:            []HarnessConfig{failProfile, noModelProfile},
		DisableAutoDiscovery: true,
	}
	r, err := NewRuntime(cfg, statePath)
	if err != nil {
		t.Fatal(err)
	}
	r.ctx = context.Background()
	defer func() { r.shutdown(); _ = r.store.Close() }()
	if err := r.store.Enroll("machine_1", "node_secret_token"); err != nil {
		t.Fatal(err)
	}

	// 1. Cold startup failure (fail-catalog) -> valid ACK accepted by Controller, no fatal error.
	if err := os.WriteFile(filepath.Join(cwd, "fail-catalog"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	cmdFail := Command{ID: "cmd_cold_fail", MachineID: "machine_1", Type: "inspect", Payload: map[string]any{"harnessId": failProfile.ID, "cwd": cwd, "kind": "catalog", "forceRefresh": true}}
	if _, err := r.store.Begin(cmdFail, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	resFail, err := r.inspection(cmdFail)
	if err != nil {
		t.Fatalf("cold startup failure returned command error: %v", err)
	}
	if err := r.store.Complete(cmdFail, map[string]any{"ok": true, "data": resFail}); err != nil {
		t.Fatal(err)
	}
	if sent, err := r.client.FlushOne(context.Background()); err != nil || !sent {
		t.Fatalf("cold startup failure ACK rejected by Controller: sent=%v err=%v", sent, err)
	}
	_ = os.Remove(filepath.Join(cwd, "fail-catalog"))

	// 2. Cold ACP no-models -> valid ACK accepted with actionable reason.
	cmdNoModels := Command{ID: "cmd_no_models", MachineID: "machine_1", Type: "inspect", Payload: map[string]any{"harnessId": noModelProfile.ID, "cwd": cwd, "kind": "catalog", "forceRefresh": true}}
	if _, err := r.store.Begin(cmdNoModels, strings.Repeat("b", 64)); err != nil {
		t.Fatal(err)
	}
	resNoModels, err := r.inspection(cmdNoModels)
	if err != nil {
		t.Fatalf("cold no-model ACP returned command error: %v", err)
	}
	if err := r.store.Complete(cmdNoModels, map[string]any{"ok": true, "data": resNoModels}); err != nil {
		t.Fatal(err)
	}
	if sent, err := r.client.FlushOne(context.Background()); err != nil || !sent {
		t.Fatalf("cold no-model ACP ACK rejected by Controller: sent=%v err=%v", sent, err)
	}

	// 3. Pre-fix persisted bad cold-catalog ACK already in durable outbox -> normalized on send,
	// accepted by Controller 200, idempotent across retries, without deleting outbox or replaying native CLI.
	legacyBad := map[string]any{
		"ok": true,
		"data": map[string]any{
			"kind":           "catalog",
			"capabilities":   map[string]any{"models": false, "skills": false, "commands": false, "nativeSessions": false, "nativeHistory": false, "modelSelection": false},
			"models":         []any{},
			"tokens":         []any{},
			"nativeSessions": []any{},
			"harnessKey":     "acp:fixture",
			"catalog": map[string]any{
				"state":         "unloaded",
				"lastAttemptAt": "2026-11-28T15:39:01Z",
				"error":         "Native catalog refresh exceeded its bounded startup budget.",
			},
		},
	}
	legacyPath := "/machines/machine_1/commands/cmd_legacy_bad/result"
	if err := r.store.Queue(legacyPath, legacyBad); err != nil {
		t.Fatal(err)
	}
	// Verify normalization is deterministic (idempotent DataHash if retried).
	firstItem, _ := r.store.First()
	norm1 := normalizeLegacyColdCatalogAck(firstItem.Path, firstItem.Body)
	norm2 := normalizeLegacyColdCatalogAck(firstItem.Path, firstItem.Body)
	if !bytes.Equal(norm1, norm2) {
		t.Fatal("legacy cold-catalog ACK normalization is not deterministic")
	}
	if sent, err := r.client.FlushOne(context.Background()); err != nil || !sent {
		t.Fatalf("legacy bad cold-catalog ACK was not normalized and accepted: sent=%v err=%v", sent, err)
	}
	if _, stillQueued := r.store.First(); stillQueued {
		t.Fatal("outbox was not drained after Controller accepted normalized legacy ACK")
	}
	// Re-queue same legacy item to verify Controller idempotency accepts the exact same normalized DataHash.
	if err := r.store.Queue(legacyPath, legacyBad); err != nil {
		t.Fatal(err)
	}
	if sent, err := r.client.FlushOne(context.Background()); err != nil || !sent {
		t.Fatalf("idempotent retry of normalized legacy ACK failed: sent=%v err=%v", sent, err)
	}

	mu.Lock()
	gotFail := accepted["cmd_cold_fail"]
	gotNoModels := accepted["cmd_no_models"]
	gotLegacy := accepted["cmd_legacy_bad"]
	mu.Unlock()
	if gotFail.Catalog == nil || gotFail.Catalog.State != "unloaded" || len(gotFail.Warnings) == 0 {
		t.Fatalf("unexpected Controller result for cold failure: %#v", gotFail)
	}
	if gotNoModels.Catalog == nil || !strings.Contains(gotNoModels.Catalog.Error, "did not advertise model choices") || len(gotNoModels.Warnings) == 0 {
		t.Fatalf("unexpected Controller result for no-model ACP: %#v", gotNoModels)
	}
	if gotLegacy.Catalog == nil || gotLegacy.Catalog.State != "unloaded" || len(gotLegacy.Warnings) != 1 || gotLegacy.Warnings[0] != gotLegacy.Catalog.Error {
		t.Fatalf("unexpected Controller result for normalized legacy ACK: %#v", gotLegacy)
	}

	// 4. Genuine invalid outbox item (complete shape except state:"ready") must NOT be rewritten
	// and must still fail as a permanentControllerError (HTTP 400 is never ignored).
	genuinelyBad := map[string]any{
		"ok": true,
		"data": map[string]any{
			"kind":           "catalog",
			"capabilities":   map[string]any{"models": false, "skills": false, "commands": false, "nativeSessions": false, "nativeHistory": false, "modelSelection": false},
			"models":         []any{},
			"tokens":         []any{},
			"nativeSessions": []any{},
			"catalog":        map[string]any{"state": "ready", "error": "not unloaded"},
		},
	}
	if err := r.store.Queue("/machines/machine_1/commands/cmd_genuinely_bad/result", genuinelyBad); err != nil {
		t.Fatal(err)
	}
	if _, err := r.client.FlushOne(context.Background()); err == nil || !permanentControllerError(err) {
		t.Fatalf("genuinely invalid ACK was rewritten or 400 was swallowed: %v", err)
	}
}

func TestNormalizeLegacyColdCatalogAckNarrowScope(t *testing.T) {
	validPath := "/machines/machine_1/commands/cmd_1/result"
	// Complete exact pre-fix emptyInspection("catalog") + catalogFailure(hasPrevious=false) base.
	validBase := `{"ok":true,"data":{"kind":"catalog","capabilities":{"models":false,"skills":false,"commands":false,"nativeSessions":false,"nativeHistory":false,"modelSelection":false},"models":[],"tokens":[],"nativeSessions":[],"harnessKey":"acp:fixture","catalog":{"state":"unloaded","lastAttemptAt":"2026-11-28T15:39:01Z","error":"Native catalog refresh exceeded its bounded startup budget."}}}`

	// Positive sanity: validBase itself MUST normalize cleanly and deterministically.
	normalized := normalizeLegacyColdCatalogAck(validPath, json.RawMessage(validBase))
	if bytes.Equal(normalized, []byte(validBase)) {
		t.Fatal("valid legacy cold-catalog base was not normalized")
	}
	if !bytes.Equal(normalized, normalizeLegacyColdCatalogAck(validPath, json.RawMessage(validBase))) {
		t.Fatal("normalization of valid legacy base is not deterministic")
	}
	var decoded struct {
		OK   bool             `json:"ok"`
		Data InspectionResult `json:"data"`
	}
	if err := json.Unmarshal(normalized, &decoded); err != nil || !decoded.OK || len(decoded.Data.Warnings) != 1 || decoded.Data.Warnings[0] != "Native catalog refresh exceeded its bounded startup budget." || decoded.Data.HarnessKey != "acp:fixture" {
		t.Fatalf("unexpected normalized legacy ACK: %s (%v)", normalized, err)
	}

	mustReplace := func(old, repl string) []byte {
		if !strings.Contains(validBase, old) {
			t.Fatalf("base fixture missing substring %q", old)
		}
		return []byte(strings.Replace(validBase, old, repl, 1))
	}

	oversizeBase := append([]byte(strings.Repeat(" ", (1<<20)-len(validBase)+1)), []byte(validBase)...)
	invalidUTF8 := bytes.Replace([]byte(validBase), []byte("budget."), []byte{'b', 'u', 'd', 0xff, 'g', 'e', 't'}, 1)

	// Every negative case mutates ONLY one feature from validBase so each boundary is genuinely exercised.
	cases := []struct {
		name string
		path string
		body []byte
	}{
		{"wrong-path", "/machines/machine_1/sessions/s1/events", []byte(validBase)},
		{"ok-false", validPath, mustReplace(`"ok":true`, `"ok":false`)},
		{"unknown-top-field", validPath, mustReplace(`"ok":true,`, `"ok":true,"extra":1,`)},
		{"non-catalog-kind", validPath, mustReplace(`"kind":"catalog"`, `"kind":"native_sessions"`)},
		{"missing-capabilities", validPath, mustReplace(`"capabilities":{"models":false,"skills":false,"commands":false,"nativeSessions":false,"nativeHistory":false,"modelSelection":false},`, ``)},
		{"null-capabilities", validPath, mustReplace(`"capabilities":{"models":false,"skills":false,"commands":false,"nativeSessions":false,"nativeHistory":false,"modelSelection":false}`, `"capabilities":null`)},
		{"empty-capabilities", validPath, mustReplace(`"capabilities":{"models":false,"skills":false,"commands":false,"nativeSessions":false,"nativeHistory":false,"modelSelection":false}`, `"capabilities":{}`)},
		{"partial-capabilities", validPath, mustReplace(`,"modelSelection":false`, ``)},
		{"null-capability-bool", validPath, mustReplace(`"models":false`, `"models":null`)},
		{"true-capability-bool", validPath, mustReplace(`"modelSelection":false`, `"modelSelection":true`)},
		{"missing-models", validPath, mustReplace(`"models":[],`, ``)},
		{"null-models", validPath, mustReplace(`"models":[]`, `"models":null`)},
		{"nonempty-models", validPath, mustReplace(`"models":[]`, `"models":[{"id":"m1","name":"M1"}]`)},
		{"missing-tokens", validPath, mustReplace(`"tokens":[],`, ``)},
		{"null-tokens", validPath, mustReplace(`"tokens":[]`, `"tokens":null`)},
		{"missing-nativeSessions", validPath, mustReplace(`"nativeSessions":[],`, ``)},
		{"null-nativeSessions", validPath, mustReplace(`"nativeSessions":[]`, `"nativeSessions":null`)},
		{"has-warning", validPath, mustReplace(`"harnessKey":"acp:fixture",`, `"warnings":["already"],"harnessKey":"acp:fixture",`)},
		{"null-warnings", validPath, mustReplace(`"harnessKey":"acp:fixture",`, `"warnings":null,"harnessKey":"acp:fixture",`)},
		{"empty-warnings-key", validPath, mustReplace(`"harnessKey":"acp:fixture",`, `"warnings":[],"harnessKey":"acp:fixture",`)},
		{"stale-state", validPath, mustReplace(`"state":"unloaded"`, `"state":"stale"`)},
		{"empty-error", validPath, mustReplace(`"error":"Native catalog refresh exceeded its bounded startup budget."`, `"error":""`)},
		{"missing-error", validPath, mustReplace(`,"error":"Native catalog refresh exceeded its bounded startup budget."`, ``)},
		{"has-fetchedAt", validPath, mustReplace(`"state":"unloaded",`, `"state":"unloaded","fetchedAt":"2026-11-28T00:00:00Z",`)},
		{"null-fetchedAt", validPath, mustReplace(`"state":"unloaded",`, `"state":"unloaded","fetchedAt":null,`)},
		{"null-harnessKey", validPath, mustReplace(`"harnessKey":"acp:fixture"`, `"harnessKey":null`)},
		{"null-lastAttemptAt", validPath, mustReplace(`"lastAttemptAt":"2026-11-28T15:39:01Z"`, `"lastAttemptAt":null`)},
		{"duplicate-key-top", validPath, mustReplace(`"ok":true,`, `"ok":true,"ok":true,`)},
		{"duplicate-key-data", validPath, mustReplace(`"kind":"catalog",`, `"kind":"catalog","kind":"catalog",`)},
		{"duplicate-key-capabilities", validPath, mustReplace(`"models":false,`, `"models":false,"models":false,`)},
		{"duplicate-key-catalog", validPath, mustReplace(`"state":"unloaded",`, `"state":"unloaded","state":"unloaded",`)},
		{"trailing-json-value", validPath, append([]byte(validBase), []byte(" {}")...)},
		{"oversize-over-1mib", validPath, oversizeBase},
		{"invalid-utf8", validPath, invalidUTF8},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := json.RawMessage(tc.body)
			got := normalizeLegacyColdCatalogAck(tc.path, raw)
			if !bytes.Equal(got, raw) {
				t.Fatalf("non-legacy payload was unexpectedly altered: len=%d => len=%d", len(raw), len(got))
			}
		})
	}
}
