package platform

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNativeConfigCodexForwardsAdvertisedEffort(t *testing.T) {
	cwd := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	adapter, _ := NewCodex(nativeCatalogProfile(t, "codex-app-server", "codex-turn"), cwd, func(string, string, map[string]any) error { return nil })
	c := adapter.(*Codex)
	defer c.Close()
	if err := c.Configure(SessionOptions{ModelID: "m123", ConfigOptions: map[string]string{"reasoning_effort": "native-deep"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	future, err := c.StartPrompt(ctx, "synthetic fixture input")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-future:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	turns := 0
	for _, call := range catalogCalls(t, cwd) {
		if stringValue(call, "method") == "turn/start" {
			turns++
			params := objectValue(call, "params")
			if stringValue(params, "effort") != "native-deep" {
				t.Fatal("effort was dropped")
			}
		}
		if stringValue(call, "method") == "config/write" {
			t.Fatal("configuration was persisted globally")
		}
	}
	if turns != 1 {
		t.Fatalf("expected one synthetic turn, got %d", turns)
	}
	if _, err = c.selectedConfig(ctx, "m123", map[string]string{"reasoning_effort": "high"}); err == nil {
		t.Fatal("accepted a guessed, unadvertised effort")
	}
}

func TestNativeConfigACPValidatesAndRestoresPartialFailure(t *testing.T) {
	cwd := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	adapter, _ := NewACP(nativeCatalogProfile(t, "acp", "acp"), cwd, func(string, string, map[string]any) error { return nil })
	a := adapter.(*ACP)
	defer a.Close()
	if _, _, err := a.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	before := len(catalogCalls(t, cwd))
	if err := a.configureSession(ctx, "", map[string]string{"thought_level": "deeper", "mode": "unknown"}); err == nil {
		t.Fatal("accepted a non-advertised group")
	}
	if after := len(catalogCalls(t, cwd)); after != before {
		t.Fatal("invalid group made native changes before validation")
	}
	err := a.configureSession(ctx, "reasoning", map[string]string{"thought_level": "deeper", "mode": "fast"})
	if err == nil || !strings.Contains(err.Error(), "prior native settings restored") || !strings.Contains(err.Error(), `"model":"small"`) {
		t.Fatalf("partial failure was not explicit: %v", err)
	}
	var actual *nativeConfigurationError
	if !errors.As(err, &actual) || actual.Result.State != "confirmed" || actual.Result.ModelID != "small" || actual.Result.ConfigOptions["thought_level"] != "off" {
		t.Fatal("recovery did not carry a typed confirmed result")
	}
	result, _ := a.Catalog(ctx)
	if result.Catalog.ModelID != "small" || configCurrentValues(result.ConfigOptions)["thought_level"] != "off" || configCurrentValues(result.ConfigOptions)["mode"] != "safe" {
		t.Fatalf("settings not restored: %#v", result.ConfigOptions)
	}
	if err := a.configureSession(ctx, "reasoning", map[string]string{"thought_level": "deeper"}); err != nil {
		t.Fatal(err)
	}
	result, _ = a.Catalog(ctx)
	if result.Catalog.ModelID != "reasoning" || configCurrentValues(result.ConfigOptions)["thought_level"] != "deeper" {
		t.Fatal("native settings did not confirm requested values")
	}
	for _, call := range catalogCalls(t, cwd) {
		method := stringValue(call, "method")
		if method == "session/prompt" {
			t.Fatal("configuration sent a prompt")
		}
	}
}

type unsafeConfigurationAdapter struct{ closed bool }

func (a *unsafeConfigurationAdapter) Open(context.Context, string) (string, Capabilities, error) {
	return "", Capabilities{}, errors.New("unused")
}
func (a *unsafeConfigurationAdapter) Prompt(context.Context, string) error {
	return errors.New("unused")
}
func (a *unsafeConfigurationAdapter) StartPrompt(context.Context, string) (<-chan error, error) {
	return nil, errors.New("unused")
}
func (a *unsafeConfigurationAdapter) Interrupt(context.Context) error                  { return nil }
func (a *unsafeConfigurationAdapter) Permission(context.Context, string, string) error { return nil }
func (a *unsafeConfigurationAdapter) Close() error                                     { a.closed = true; return nil }
func (a *unsafeConfigurationAdapter) StartConfiguredMessage(context.Context, string, string, []string, map[string]string) (<-chan error, error) {
	return nil, nativeConfigFailure(errors.New("fixture restoration failed"), false, map[string]string{"state": "unconfirmed"})
}

func TestNativeConfigUnknownClosesSessionAndCarriesACK(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), "http://127.0.0.1:24000")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.Enroll("machine-fixture", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	if err = store.SetActive("session-fixture", true); err != nil {
		t.Fatal(err)
	}
	if err = store.SetActive("other-session", true); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()
	adapter := &unsafeConfigurationAdapter{}
	other := &unsafeConfigurationAdapter{}
	r := &Runtime{store: store, ctx: ctx, sessions: map[string]*ownedSession{"session-fixture": {adapter: adapter, ctx: sessionCtx, cancel: sessionCancel, ready: true}, "other-session": {adapter: other, ctx: ctx, ready: true}}, fatal: make(chan error, 1)}
	command := Command{ID: "configuration-fixture", MachineID: "machine-fixture", SessionID: "session-fixture", Type: "message", Payload: map[string]any{"text": "synthetic input", "configOptions": map[string]any{"mode": "fast"}}}
	if _, err = store.Begin(command, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	future, err := r.beginPrompt(command)
	if err == nil || future != nil || !adapter.closed {
		t.Fatalf("unknown configuration remained usable: %v", err)
	}
	if _, sessionErr := r.session("session-fixture"); sessionErr == nil {
		t.Fatal("closed unknown configuration session remained addressable")
	}
	if _, sessionErr := r.session("other-session"); sessionErr != nil || other.closed || ctx.Err() != nil {
		t.Fatal("uncertain configuration stopped another owned session or the Node")
	}
	r.completeCommand(command, err, false)
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.data.ActiveSessions["session-fixture"] {
		t.Fatal("unknown session retained active recovery metadata")
	}
	if !store.data.ActiveSessions["other-session"] {
		t.Fatal("unrelated active session was cleared")
	}
	raw, _ := json.Marshal(store.data.Commands[command.ID].Result)
	var ack map[string]any
	_ = json.Unmarshal(raw, &ack)
	if boolValue(ack, "ok") || stringValue(objectValue(ack, "configResult"), "state") != "unknown" {
		t.Fatalf("typed failure ACK missing: %s", raw)
	}
	for _, item := range store.data.Outbox {
		var body map[string]any
		_ = json.Unmarshal(item.Body, &body)
		for _, raw := range arrayValue(body, "events") {
			event, _ := raw.(map[string]any)
			if stringValue(event, "type") == "status" && stringValue(objectValue(event, "data"), "status") == "idle" {
				t.Fatal("unknown session was returned to idle")
			}
		}
	}
}

func TestNativeConfigPiRestoresModelAndLevel(t *testing.T) {
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "reject-thinking"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	profile := nativeCatalogProfile(t, "pi-rpc", "pi")
	adapter, _ := NewPi(profile, cwd, func(string, string, map[string]any) error { return nil })
	p := adapter.(*Pi)
	ready := make(chan struct{})
	wire, err := StartWire(profile, cwd, func(m map[string]any) { <-ready; p.onMessage(m) }, p.onExit)
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	p.wire = wire
	p.mu.Unlock()
	close(ready)
	defer p.Close()
	err = p.configureSession(ctx, "fixture/reasoning", map[string]string{"thinking_level": "deeper"})
	if err == nil || !strings.Contains(err.Error(), "prior native settings restored") || !strings.Contains(err.Error(), `"model":"fixture/small"`) {
		t.Fatalf("Pi partial failure not restored: %v", err)
	}
	options, model, err := p.nativeConfig(ctx)
	if err != nil || model != "fixture/small" || configCurrentValues(options)["thinking_level"] != "off" {
		t.Fatalf("Pi state mismatch %s %v", model, err)
	}
	if err = p.configureSession(ctx, "fixture/reasoning", map[string]string{"thinking_level": "deep"}); err != nil {
		t.Fatal(err)
	}
	for _, call := range catalogCalls(t, cwd) {
		if stringValue(call, "type") == "prompt" {
			t.Fatal("settings sent a prompt")
		}
		if _, exists := call["persist"]; exists {
			t.Fatal("session settings requested global persistence")
		}
	}
}

func TestNativeConfigACPUnconfirmedRestorationIsUnknown(t *testing.T) {
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "reject-restore"), []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	adapter, _ := NewACP(nativeCatalogProfile(t, "acp", "acp"), cwd, func(string, string, map[string]any) error { return nil })
	a := adapter.(*ACP)
	defer a.Close()
	if _, _, err := a.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	err := a.configureSession(ctx, "reasoning", map[string]string{"thought_level": "deeper", "mode": "fast"})
	var actual *nativeConfigurationError
	if !errors.As(err, &actual) || actual.Result.State != "unknown" || actual.Result.ModelID != "" || len(actual.Result.ConfigOptions) > 0 {
		t.Fatalf("unconfirmed rollback was advertised as applied: %v", err)
	}
}

func TestNativeConfigACKBoundsErrorAndPreservesTypedChoices(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), "http://127.0.0.1:24000")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err = store.Enroll("machine-fixture", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	c := Command{ID: "bounded-configuration", MachineID: "machine-fixture", SessionID: "session-fixture", Type: "message"}
	if _, err = store.Begin(c, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	r := &Runtime{store: store}
	r.completeCommand(c, nativeConfigFailure(errors.New(strings.Repeat("中", 3000)), true, map[string]string{"model": "native-model", "thought_level": "native-deep"}), false)
	store.mu.Lock()
	defer store.mu.Unlock()
	result := store.data.Commands[c.ID].Result
	message := stringValue(result, "error")
	if len(message) > 2048 || !strings.HasSuffix(message, "…") {
		t.Fatalf("error exceeds command ACK limit (%d bytes)", len(message))
	}
	raw, _ := json.Marshal(result)
	var decoded map[string]any
	_ = json.Unmarshal(raw, &decoded)
	actual := objectValue(decoded, "configResult")
	if stringValue(actual, "state") != "confirmed" || stringValue(actual, "modelId") != "native-model" || stringValue(objectValue(actual, "configOptions"), "thought_level") != "native-deep" {
		t.Fatal("bounding human text discarded typed native choices")
	}
}

func TestNativeConfigMetadataBoundaryAndOpaqueIdentity(t *testing.T) {
	for _, invalid := range []string{"\tvalue", "value\a", "\x00", " \t ", strings.Repeat("x", 257)} {
		if validConfigIdentity(invalid) {
			t.Fatal("accepted an invalid opaque identity")
		}
	}
	const opaque = " native value with spaces "
	if !validConfigIdentity(opaque) {
		t.Fatal("ordinary spaces were incorrectly rejected")
	}
	entry := func(current string, value any) map[string]any {
		return map[string]any{"id": "native-setting", "type": "select", "name": " Native\tSetting\nName ", "category": strings.Repeat("c", 200), "currentValue": current, "options": []any{map[string]any{"value": value, "name": "\nChoice\tName", "description": "safe\a description"}}}
	}
	options, err := nativeSelectOptions([]any{entry(opaque, opaque)})
	if err != nil || len(options) != 1 || options[0].CurrentValue != opaque || options[0].Options[0].Value != opaque {
		t.Fatal("native identities were normalized instead of preserved")
	}
	if len(options[0].Category) > 128 || strings.ContainsAny(options[0].Name, "\r\n\t") || strings.ContainsAny(options[0].Options[0].Name, "\r\n\t") || strings.ContainsRune(options[0].Options[0].Description, '\a') {
		t.Fatal("human metadata violates the Controller's boundary")
	}
	for _, bad := range []map[string]any{entry(strings.Repeat("x", 257), opaque), entry(opaque, "value\tbad"), entry("unknown-current", opaque), entry(opaque, true)} {
		if _, err := nativeSelectOptions([]any{bad}); err == nil {
			t.Fatal("malformed native metadata was accepted")
		}
	}
	adapter, _ := NewACP(HarnessConfig{}, "", func(string, string, map[string]any) error { return nil })
	a := adapter.(*ACP)
	a.acceptSettings(map[string]any{"configOptions": []any{entry(strings.Repeat("x", 257), opaque)}})
	if _, err := a.Catalog(context.Background()); err == nil {
		t.Fatal("unsafe current identity could reach an inspection ACK")
	}
	a.acceptSettings(map[string]any{"configOptions": []any{entry(opaque, opaque)}})
	if _, err := a.Catalog(context.Background()); err != nil {
		t.Fatal("valid replacement native metadata did not recover")
	}
}
