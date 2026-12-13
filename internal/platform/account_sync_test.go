package platform

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type memoryAccountKeyring struct {
	available bool
	entries   map[string]string
}

func (m *memoryAccountKeyring) Available() bool { return m != nil && m.available }
func (m *memoryAccountKeyring) Get(service, user string) (string, bool, error) {
	if !m.Available() {
		return "", false, nil
	}
	value, ok := m.entries[service+":"+user]
	return value, ok, nil
}
func (m *memoryAccountKeyring) Set(service, user, secret string) error {
	if m.entries == nil {
		m.entries = map[string]string{}
	}
	m.entries[service+":"+user] = secret
	return nil
}
func (m *memoryAccountKeyring) Delete(service, user string) error {
	delete(m.entries, service+":"+user)
	return nil
}

type accountSyncFixture struct {
	engine  *AccountSync
	home    string
	env     map[string]string
	keyring *memoryAccountKeyring
}

func newAccountSyncFixture(t *testing.T) accountSyncFixture {
	t.Helper()
	home := t.TempDir()
	engine, err := NewAccountSync(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	kr := &memoryAccountKeyring{available: false, entries: map[string]string{}}
	f := accountSyncFixture{engine: engine, home: home, env: map[string]string{}, keyring: kr}
	engine.getenv = func(key string) string { return f.env[key] }
	engine.keyring = kr
	engine.inspectCodex = nil
	engine.inspectAntigravity = nil
	engine.resolve = func(profile HarnessConfig) (accountSyncPaths, error) {
		root := filepath.Join(home, accountVendor(profile))
		return accountSyncPaths{
			Auth: filepath.Join(root, "auth.json"), StandaloneAuth: filepath.Join(root, "standalone.json"),
			Settings: filepath.Join(root, "settings.json"),
			Config:   filepath.Join(root, "config.toml"), HostADC: filepath.Join(home, "host-adc.json"),
		}, nil
	}
	return f
}

func writeAccountFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := syncAtomic(path, []byte(content)); err != nil {
		t.Fatal(err)
	}
}

func readAccountFixture(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func assertAccountAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("expected absent file %s: %v", filepath.Base(path), err)
	}
}

func assertAccountPrivate(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkPrivateFile(path, info); err != nil {
		t.Fatal(err)
	}
}

func accountTestPayload(vendor, format, kind, raw, token string) AccountPayloadEnvelope {
	p := AccountPayloadEnvelope{Version: 1, Vendor: vendor, Format: format, AuthKind: kind, Token: token}
	if raw != "" {
		p.RawJSON = json.RawMessage(raw)
	}
	return p
}

func TestAccountSyncAllDriversLifecycle(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		vendor string
		p      AccountPayloadEnvelope
	}{
		{"codex", accountTestPayload("codex", "codex_auth_json_v1", "oauth_session", `{"tokens":{"access_token":"secret-codex-access","refresh_token":"secret-codex-refresh"},"auth_mode":"chatgpt","future":{"keep":true}}`, "")},
		{"pi", AccountPayloadEnvelope{Version: 1, Vendor: "pi", Format: "pi_auth_providers_v1", AuthKind: "provider_bundle", Providers: map[string]json.RawMessage{"anthropic": json.RawMessage(`{"type":"api_key","key":"secret-pi-key","future":true}`)}}},
		{"opencode", AccountPayloadEnvelope{Version: 1, Vendor: "opencode", Format: "opencode_auth_providers_v1", AuthKind: "provider_bundle", Providers: map[string]json.RawMessage{"openai": json.RawMessage(`{"type":"api","key":"secret-opencode-key","future":true}`)}}},
		{"claude", accountTestPayload("claude", "claude_credentials_v1", "oauth_session", `{"claudeAiOauth":{"accessToken":"secret-claude-oauth","subscriptionType":"pro"},"future":true}`, "")},
		{"qwen", AccountPayloadEnvelope{Version: 1, Vendor: "qwen", Format: "qwen_oauth_v1", AuthKind: "oauth_session", RawJSON: json.RawMessage(`{"access_token":"secret-qwen-oauth","future":true}`), ConfigFields: map[string]string{"selectedType": "qwen-oauth"}}},
		{"copilot", accountTestPayload("copilot", "copilot_token_v1", "api_key", "", "secret-copilot-pat")},
		{"antigravity", accountTestPayload("antigravity", "antigravity_adc_v1", "service_credentials", `{"type":"authorized_user","client_id":"fixture","refresh_token":"secret-agy-adc","future":true}`, "")},
	} {
		t.Run(test.vendor, func(t *testing.T) {
			f := newAccountSyncFixture(t)
			p := HarnessConfig{ID: test.vendor, Command: "never-executed-account-fixture"}
			state, err := f.engine.Inspect(ctx, p, "")
			if err != nil || state.Status != "signed_out" || !state.Capabilities.CanPush || state.Quotas == nil {
				t.Fatalf("initial inspection: %+v, %v", state, err)
			}
			result, err := f.engine.Apply(ctx, p, test.p, nil, "")
			if err != nil || !result.Applied || result.State == nil || result.State.Status != "authenticated" || !strings.HasPrefix(result.BackupID, "acctbak_") {
				t.Fatalf("apply: %+v, %v", result, err)
			}
			expectedHash, _ := test.p.PayloadHash()
			if result.State.LocalPayloadHash != expectedHash {
				t.Fatal("applied account immediately drifted from its cloud envelope")
			}
			backupPath := filepath.Join(f.engine.dir, "backups", result.BackupID+".json")
			assertAccountPrivate(t, backupPath)
			paths, _ := f.engine.resolve(p)
			for _, path := range []string{paths.Auth, paths.Settings, f.engine.envPath(p.ID), f.engine.adcPath(p.ID), f.engine.payloadStatePath(p.ID)} {
				if _, err := os.Stat(path); err == nil {
					assertAccountPrivate(t, path)
				}
			}
			captured, err := f.engine.Capture(ctx, p, nil)
			if err != nil || captured.Vendor != test.vendor || captured.Format != test.p.Format {
				t.Fatalf("capture: %s, %v", captured.Format, err)
			}
			hash, _ := captured.PayloadHash()
			if hash != expectedHash {
				t.Fatal("capture lost unknown upstream fields or credentials")
			}
			if len(captured.RawJSON) > 0 {
				var pretty bytes.Buffer
				if err := json.Indent(&pretty, captured.RawJSON, "", "  "); err != nil {
					t.Fatal(err)
				}
				target := paths.Auth
				if test.vendor == "antigravity" {
					target = f.engine.adcPath(p.ID)
				}
				writeAccountFixture(t, target, pretty.String())
				after, err := f.engine.Inspect(ctx, p, "")
				if err != nil || after.LocalPayloadHash != expectedHash {
					t.Fatal("whitespace caused false account drift", err)
				}
			}
			selected := []string(nil)
			for id := range test.p.Providers {
				selected = append(selected, id)
			}
			cleared, err := f.engine.Clear(ctx, p, selected, "")
			if err != nil || !cleared.Cleared || cleared.BackupID == result.BackupID || cleared.State.Status != "signed_out" {
				t.Fatalf("clear: %+v, %v", cleared, err)
			}
			restored, err := f.engine.Rollback(ctx, p, cleared.BackupID, "")
			if err != nil || !restored.RolledBack || restored.State.LocalPayloadHash != expectedHash {
				t.Fatalf("clear rollback: %+v, %v", restored, err)
			}
			restored, err = f.engine.Rollback(ctx, p, result.BackupID, "")
			if err != nil || !restored.RolledBack || restored.State.Status != "signed_out" {
				t.Fatalf("initial rollback: %+v, %v", restored, err)
			}
			assertAccountAbsent(t, paths.Auth)
			assertAccountAbsent(t, f.engine.envPath(p.ID))
			assertAccountAbsent(t, f.engine.payloadStatePath(p.ID))
			if test.vendor == "qwen" {
				assertAccountAbsent(t, paths.Settings)
			}
			if test.vendor == "antigravity" {
				assertAccountAbsent(t, f.engine.adcPath(p.ID))
			}
			public, _ := json.Marshal(result)
			if strings.Contains(string(public), "secret-") || strings.Contains(string(public), "refresh_token") || strings.Contains(string(public), "accessToken") {
				t.Fatal("credential material escaped into public metadata")
			}
		})
	}
}

func TestAccountSyncProviderPartialPullMergeClearAndDrift(t *testing.T) {
	for _, vendor := range []string{"pi", "opencode"} {
		t.Run(vendor, func(t *testing.T) {
			f := newAccountSyncFixture(t)
			profile := HarnessConfig{ID: vendor}
			paths, _ := f.engine.resolve(profile)
			const original = "{\n  \"keep\": {\"type\":\"oauth\",\"refresh\":\"original-refresh\",\"future\":{\"a\":1}},\n  \"replace\": {\"type\":\"api_key\",\"key\":\"old-key\"},\n  \"env\": {\"type\":\"api_key\",\"key\":\"$LOCAL_KEY\"},\n  \"cmd\": {\"type\":\"api_key\",\"key\":\"!secret-command\"}\n}\n"
			writeAccountFixture(t, paths.Auth, original)
			state, err := f.engine.Inspect(context.Background(), profile, "")
			if err != nil || len(state.Providers) != 4 || state.Providers[0].Portable || state.Providers[1].Portable || !state.Providers[2].Portable {
				t.Fatalf("provider inspection: %+v, %v", state.Providers, err)
			}
			captured, err := f.engine.Capture(context.Background(), profile, []string{"keep"})
			if err != nil || len(captured.Providers) != 1 || captured.Providers["keep"] == nil {
				t.Fatal("partial pull did not select exactly the portable provider", err)
			}
			all, err := f.engine.Capture(context.Background(), profile, nil)
			if err != nil || len(all.Providers) != 2 {
				t.Fatal("capture included nonportable entries", err)
			}
			incoming := AccountPayloadEnvelope{Version: 1, Vendor: vendor, Format: vendor + "_auth_providers_v1", AuthKind: "provider_bundle", Providers: map[string]json.RawMessage{"replace": json.RawMessage(`{"type":"api_key","key":"new-secret-key","upstreamField":42}`)}}
			result, err := f.engine.Apply(context.Background(), profile, incoming, nil, "")
			if err != nil {
				t.Fatal(err)
			}
			merged, _, _ := accountReadObject(paths.Auth)
			old, _ := accountJSONObject([]byte(original))
			for _, id := range []string{"keep", "env", "cmd"} {
				if !bytes.Equal(merged[id], old[id]) {
					t.Fatalf("merge changed unrelated provider %s", id)
				}
			}
			expectedHash, _ := incoming.PayloadHash()
			if result.State.LocalPayloadHash != expectedHash {
				t.Fatal("unrelated providers caused false drift")
			}
			merged["keep"] = json.RawMessage(`{"type":"oauth","refresh":"unrelated-rotation"}`)
			updated, _ := json.Marshal(merged)
			writeAccountFixture(t, paths.Auth, string(updated))
			state, err = f.engine.Inspect(context.Background(), profile, "")
			if err != nil || state.LocalPayloadHash != expectedHash {
				t.Fatal("unrelated provider rotation changed the synced account hash", err)
			}
			merged["replace"] = json.RawMessage(`{"type":"api_key","key":"rotated-key"}`)
			updated, _ = json.Marshal(merged)
			writeAccountFixture(t, paths.Auth, string(updated))
			state, err = f.engine.Inspect(context.Background(), profile, "")
			if err != nil || state.LocalPayloadHash == expectedHash {
				t.Fatal("synced provider drift was hidden", err)
			}
			before := readAccountFixture(t, paths.Auth)
			_, err = f.engine.Clear(context.Background(), profile, nil, "")
			if err != nil || !bytes.Equal(before, readAccountFixture(t, paths.Auth)) {
				t.Fatal("clear without provider selection destroyed native accounts", err)
			}
			clear, err := f.engine.Clear(context.Background(), profile, []string{"replace"}, "")
			if err != nil || !clear.Cleared {
				t.Fatal(err)
			}
			merged, _, _ = accountReadObject(paths.Auth)
			if merged["replace"] != nil || len(merged) != 3 {
				t.Fatal("partial clear touched unrelated providers")
			}
			if _, err := f.engine.Rollback(context.Background(), profile, result.BackupID, ""); err != nil || string(readAccountFixture(t, paths.Auth)) != original {
				t.Fatal("rollback did not restore exact original provider bytes", err)
			}
			for _, malicious := range []string{`{"key":"!echo execute"}`, `{"nested":{"tokens":["safe"," !execute"]}}`} {
				incoming.Providers["replace"] = json.RawMessage(malicious)
				if _, err := f.engine.Apply(context.Background(), profile, incoming, nil, ""); err == nil {
					t.Fatal("accepted executable credential entry")
				}
				if string(readAccountFixture(t, paths.Auth)) != original {
					t.Fatal("rejected push modified credentials")
				}
			}
			incoming.Providers = map[string]json.RawMessage{"replace": json.RawMessage(`{"type":"api_key","key":"updated-key"}`), "_schema": json.RawMessage(`2`)}
			if _, err := f.engine.Apply(context.Background(), profile, incoming, nil, ""); err != nil {
				t.Fatal("harmless upstream provider-file metadata was rejected", err)
			}
			merged, _, _ = accountReadObject(paths.Auth)
			if string(merged["_schema"]) != "2" || merged["keep"] == nil {
				t.Fatal("provider merge lost upstream metadata or unrelated credentials")
			}
		})
	}
}

func TestAccountSyncCodexKeyringAPIKeyAndCLI(t *testing.T) {
	f := newAccountSyncFixture(t)
	profile := HarnessConfig{ID: "codex", Protocol: "codex-app-server"}
	paths, _ := f.engine.resolve(profile)
	writeAccountFixture(t, paths.Config, "cli_auth_credentials_store = \"keyring\"\n")
	state, err := f.engine.Inspect(context.Background(), profile, "")
	if err != nil || state.StorageMode != "keyring" || state.Capabilities.CanPull || state.Capabilities.PullBlockedReason != codexKeyringGuidance {
		t.Fatalf("keyring inspection: %+v, %v", state, err)
	}
	if _, err := f.engine.Capture(context.Background(), profile, nil); err == nil {
		t.Fatal("captured nonexistent keyring credentials")
	}
	apiKey := accountTestPayload("codex", "codex_api_key_v1", "api_key", "", "secret-openai-api-key")
	result, err := f.engine.Apply(context.Background(), profile, apiKey, nil, "")
	if err != nil || len(result.Warnings) == 0 || result.State.AuthKind != "api_key" {
		t.Fatal("API key apply omitted keyring warning", err)
	}
	captured, err := f.engine.Capture(context.Background(), profile, nil)
	if err != nil || captured.Format != "codex_auth_json_v1" || !strings.Contains(string(captured.RawJSON), "secret-openai-api-key") {
		t.Fatal("Codex API-key auth.json capture failed", err)
	}
	expectedHash, _ := apiKey.PayloadHash()
	state, err = f.engine.Inspect(context.Background(), profile, "")
	if err != nil || state.LocalPayloadHash != expectedHash {
		t.Fatal("Codex API-key shorthand caused false envelope drift", err)
	}
	profile.Command, err = os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	called := false
	f.engine.inspectCodex = func(ctx context.Context, got HarnessConfig, cwd string) (InspectionResult, error) {
		called = true
		return InspectionResult{Account: &NativeAccount{Status: "authenticated", AuthType: "chatgpt", Email: "fixture@example.com", Plan: "pro", QuotaStatus: "available", Quotas: []NativeAccountQuota{{ID: "codex:primary", UsedPercent: 24, WindowMinutes: 300}}}}, nil
	}
	state, err = f.engine.Inspect(context.Background(), profile, f.home)
	if err != nil || !called || state.Email != "fixture@example.com" || state.Plan != "pro" || len(state.Quotas) != 1 {
		t.Fatal("optional Codex inspection omitted public metadata", err)
	}
	called = false
	if _, err := f.engine.Inspect(context.Background(), profile, filepath.Join(f.home, "absent-cwd")); err != nil || called {
		t.Fatal("Codex inspector ran with an invalid cwd", err)
	}
	assertAccountPrivate(t, paths.Auth)
}

func TestAccountSyncClaudeQwenManagedKeysAndExactCompanionRollback(t *testing.T) {
	ctx := context.Background()
	t.Run("claude", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		p := HarnessConfig{ID: "claude"}
		paths, _ := f.engine.resolve(p)
		const original = "{ \"claudeAiOauth\": { \"accessToken\": \"old-oauth\", \"subscriptionType\": \"max\" }, \"unknown\": 123 }\n"
		writeAccountFixture(t, paths.Auth, original)
		f.env["ANTHROPIC_API_KEY"] = "host-override-key"
		state, err := f.engine.Inspect(ctx, p, "")
		if err != nil || !reflect.DeepEqual(state.EnvOverrides, []string{"ANTHROPIC_API_KEY"}) || state.Plan != "max" {
			t.Fatal("missing Claude override/plan metadata", err)
		}
		apiKey := accountTestPayload("claude", "claude_api_key_v1", "api_key", "", "managed-anthropic-secret")
		result, err := f.engine.Apply(ctx, p, apiKey, nil, "")
		if err != nil || result.PushMode != "managed_env" || result.State.StorageMode != "managed_env" {
			t.Fatal("Claude managed API key not active", err)
		}
		captured, err := f.engine.Capture(ctx, p, nil)
		if err != nil || captured.Token != apiKey.Token {
			t.Fatal("Claude managed key capture failed", err)
		}
		oauth := accountTestPayload("claude", "claude_credentials_v1", "oauth_session", `{"claudeAiOauth":{"accessToken":"new-oauth","subscriptionType":"pro"},"upstream":true}`, "")
		applied, err := f.engine.Apply(ctx, p, oauth, nil, "")
		if err != nil || len(applied.State.Warnings) == 0 || applied.State.AuthKind != "oauth_session" {
			t.Fatal("Claude OAuth push omitted host key warning", err)
		}
		assertAccountAbsent(t, f.engine.envPath(p.ID))
		if _, err := f.engine.Rollback(ctx, p, applied.BackupID, ""); err != nil {
			t.Fatal(err)
		}
		managed, _ := f.engine.ManagedEnv(p.ID)
		if managed["ANTHROPIC_API_KEY"] != apiKey.Token || string(readAccountFixture(t, paths.Auth)) != original {
			t.Fatal("OAuth rollback did not restore managed env and original native bytes")
		}
		if _, err := f.engine.Rollback(ctx, p, result.BackupID, ""); err != nil {
			t.Fatal(err)
		}
		assertAccountAbsent(t, f.engine.envPath(p.ID))
	})
	t.Run("qwen", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		p := HarnessConfig{ID: "qwen"}
		paths, _ := f.engine.resolve(p)
		const settings = "{\n  \"theme\":\"dark\", \"security\":{\"other\":true,\"auth\":{\"selectedType\":\"old-type\",\"other\":7}},\"future\":[1,2]\n}\n"
		const original = "{ \"access_token\": \"old-qwen-token\", \"expiry_date\": 1, \"future\": true }\n"
		const managed = "{ \"OPENAI_API_KEY\": \"old-managed-api-key\" }\n"
		writeAccountFixture(t, paths.Settings, settings)
		writeAccountFixture(t, paths.Auth, original)
		writeAccountFixture(t, f.engine.envPath(p.ID), managed)
		oauth := accountTestPayload("qwen", "qwen_oauth_v1", "oauth_session", `{"access_token":"new-qwen-token","expiry_date":1,"upstream":{"a":true}}`, "")
		oauth.ConfigFields = map[string]string{"selectedType": "qwen-oauth"}
		result, err := f.engine.Apply(ctx, p, oauth, nil, "")
		if err != nil || result.State.AuthType != "qwen-oauth" || len(result.State.Warnings) == 0 {
			t.Fatal("Qwen OAuth verification failed", err)
		}
		var got map[string]any
		if json.Unmarshal(readAccountFixture(t, paths.Settings), &got) != nil || got["theme"] != "dark" || got["future"] == nil || objectValue(got, "security")["other"] != true || objectValue(objectValue(got, "security"), "auth")["other"] != float64(7) {
			t.Fatal("Qwen settings merge lost unrelated fields")
		}
		if _, err := f.engine.Rollback(ctx, p, result.BackupID, ""); err != nil {
			t.Fatal(err)
		}
		if string(readAccountFixture(t, paths.Auth)) != original || string(readAccountFixture(t, paths.Settings)) != settings || string(readAccountFixture(t, f.engine.envPath(p.ID))) != managed {
			t.Fatal("Qwen rollback did not restore exact companion and managed-env bytes")
		}
		apiKey := accountTestPayload("qwen", "qwen_api_key_v1", "api_key", "", "new-dashscope-secret")
		keyResult, err := f.engine.Apply(ctx, p, apiKey, nil, "")
		if err != nil || keyResult.PushMode != "managed_env" {
			t.Fatal(err)
		}
		env, _ := f.engine.ManagedEnv(p.ID)
		if env["OPENAI_API_KEY"] != apiKey.Token || env["DASHSCOPE_API_KEY"] != apiKey.Token {
			t.Fatal("Qwen managed keys were not written")
		}
		captured, err := f.engine.Capture(ctx, p, nil)
		if err != nil || captured.Format != "qwen_api_key_v1" || captured.Token != apiKey.Token {
			t.Fatal("Qwen API key capture failed", err)
		}
	})
}

func TestAccountSyncCopilotAndAntigravitySources(t *testing.T) {
	ctx := context.Background()
	t.Run("copilot", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		p := HarnessConfig{ID: "copilot"}
		paths, _ := f.engine.resolve(p)
		const original = "{ \"github_token\":\"native-github-secret\", \"theme\":\"dark\",\"future\":true }\n"
		writeAccountFixture(t, paths.Auth, original)
		captured, err := f.engine.Capture(ctx, p, nil)
		if err != nil || captured.Token != "native-github-secret" {
			t.Fatal("Copilot native token capture failed", err)
		}
		payload := accountTestPayload("copilot", "copilot_token_v1", "api_key", "", "managed-github-secret")
		result, err := f.engine.Apply(ctx, p, payload, nil, "")
		if err != nil || result.State.StorageMode != "managed_env" {
			t.Fatal("Copilot managed key push failed", err)
		}
		for _, name := range []string{"COPILOT_GITHUB_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"} {
			f.env[name] = "host-" + name
		}
		state, err := f.engine.Inspect(ctx, p, "")
		if err != nil || state.StorageMode != "env" || !reflect.DeepEqual(state.EnvOverrides, []string{"COPILOT_GITHUB_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"}) {
			t.Fatal("Copilot host env precedence was not detected", err)
		}
		captured, err = f.engine.Capture(ctx, p, nil)
		if err != nil || captured.Token != payload.Token {
			t.Fatal("Copilot capture copied a host env token instead of portable managed credentials", err)
		}
		clear, err := f.engine.Clear(ctx, p, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		obj, _, _ := accountReadObject(paths.Auth)
		if obj["github_token"] != nil || accountString(obj, "theme") != "dark" || obj["future"] == nil {
			t.Fatal("Copilot clear wiped unrelated configuration")
		}
		if _, err := f.engine.Rollback(ctx, p, clear.BackupID, ""); err != nil || string(readAccountFixture(t, paths.Auth)) != original {
			t.Fatal("Copilot rollback lost native configuration", err)
		}
		// JSONC config.json with // comments must inspect cleanly without failing and be preserved on clear.
		const commented = "// User preferences\n{\n  \"theme\": \"dark\" /* inline */\n}\n"
		for k := range f.env {
			delete(f.env, k)
		}
		if _, err := f.engine.Clear(ctx, p, nil, ""); err != nil {
			t.Fatal(err)
		}
		writeAccountFixture(t, paths.Auth, commented)
		jsoncState, err := f.engine.Inspect(ctx, p, "")
		if err != nil || jsoncState.Capabilities.CanPull || jsoncState.Capabilities.PullBlockedReason == "" {
			t.Fatalf("Copilot JSONC config inspect failed: %+v, %v", jsoncState, err)
		}
		jsoncClear, err := f.engine.Clear(ctx, p, nil, "")
		if err != nil || string(readAccountFixture(t, paths.Auth)) != commented || len(jsoncClear.Warnings) == 0 {
			t.Fatalf("Copilot clear modified JSONC config: %+v, %v", jsoncClear, err)
		}
	})
	t.Run("antigravity", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		p := HarnessConfig{ID: "antigravity"}
		paths, _ := f.engine.resolve(p)
		const hostADC = `{"type":"service_account","private_key":"host-adc-secret","future":true}`
		writeAccountFixture(t, paths.HostADC, hostADC)
		captured, err := f.engine.Capture(ctx, p, nil)
		if err != nil || captured.Format != "antigravity_adc_v1" || !strings.Contains(string(captured.RawJSON), "host-adc-secret") {
			t.Fatal("host ADC was not detected", err)
		}
		payload := accountTestPayload("antigravity", "antigravity_adc_v1", "service_credentials", `{"type":"authorized_user","refresh_token":"managed-adc-secret","future":1}`, "")
		result, err := f.engine.Apply(ctx, p, payload, nil, "")
		if err != nil || result.State.StorageMode != "managed_env" {
			t.Fatal("Antigravity ADC push failed", err)
		}
		env, err := f.engine.ManagedEnv(p.ID)
		if err != nil || env["AGY_ADC_AUTH"] != "true" || env["GOOGLE_APPLICATION_CREDENTIALS"] != f.engine.adcPath(p.ID) {
			t.Fatal("managed ADC environment missing", err)
		}
		assertAccountPrivate(t, env["GOOGLE_APPLICATION_CREDENTIALS"])
		captured, err = f.engine.Capture(ctx, p, nil)
		if err != nil || !strings.Contains(string(captured.RawJSON), "managed-adc-secret") {
			t.Fatal("managed ADC did not take precedence", err)
		}
		clear, err := f.engine.Clear(ctx, p, nil, "")
		if err != nil || len(clear.Warnings) == 0 || string(readAccountFixture(t, paths.HostADC)) != hostADC {
			t.Fatal("clear modified host ADC", err)
		}
		assertAccountAbsent(t, f.engine.adcPath(p.ID))
		if _, err := f.engine.Rollback(ctx, p, clear.BackupID, ""); err != nil {
			t.Fatal(err)
		}
		if _, err := f.engine.Rollback(ctx, p, result.BackupID, ""); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(paths.HostADC); err != nil {
			t.Fatal(err)
		}
		const originalToken = " original-headless-secret\n"
		writeAccountFixture(t, paths.Auth, originalToken)
		captured, err = f.engine.Capture(ctx, p, nil)
		if err != nil || captured.Format != "antigravity_oauth_token_v1" || captured.Token != "original-headless-secret" {
			t.Fatal("headless token capture failed", err)
		}
		token := accountTestPayload("antigravity", "antigravity_oauth_token_v1", "oauth_session", "", "new-headless-secret")
		result, err = f.engine.Apply(ctx, p, token, nil, "")
		if err != nil || result.State.StorageMode != "file" || string(readAccountFixture(t, paths.Auth)) != token.Token {
			t.Fatal("headless token push failed", err)
		}
		if _, err := f.engine.Rollback(ctx, p, result.BackupID, ""); err != nil || string(readAccountFixture(t, paths.Auth)) != originalToken {
			t.Fatal("headless rollback lost exact native token bytes", err)
		}
	})
	t.Run("antigravity_keyring", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		f.keyring.available = true
		p := HarnessConfig{ID: "antigravity"}
		paths, _ := f.engine.resolve(p)
		const originalKeyring = `{"auth_method":"oauth","id_token_email":"alice@example.test","token":{"access_token":"ya29.alice","refresh_token":"1//alice-refresh","token_type":"Bearer"}}`
		const originalStandalone = `{"auth_method":"oauth","id_token_email":"legacy@example.test","token":{"refresh_token":"1//legacy"}}`
		f.keyring.entries["gemini:antigravity"] = originalKeyring
		writeAccountFixture(t, paths.StandaloneAuth, originalStandalone)

		state, err := f.engine.Inspect(ctx, p, "")
		if err != nil || state.Status != "authenticated" || state.StorageMode != "keyring" || state.Email != "alice@example.test" || !state.Capabilities.CanPull {
			t.Fatalf("antigravity keyring inspect failed: %+v, %v", state, err)
		}
		captured, err := f.engine.Capture(ctx, p, nil)
		if err != nil || captured.Format != "antigravity_oauth_token_v1" || !strings.Contains(captured.Token, "1//alice-refresh") {
			t.Fatalf("antigravity keyring capture failed: %+v, %v", captured, err)
		}
		// Cockpit-Tools-style short JSON must normalize cleanly and update both keyring & existing standalone file.
		cockpitShort := normalizeAntigravityOAuthToken(`[{"email":"bob@example.test","refresh_token":"1//bob-refresh"}]`)
		pushPayload := accountTestPayload("antigravity", "antigravity_oauth_token_v1", "oauth_session", "", cockpitShort)
		applied, err := f.engine.Apply(ctx, p, pushPayload, nil, "")
		if err != nil || !applied.Applied || applied.State.Email != "bob@example.test" || applied.State.StorageMode != "keyring" {
			t.Fatalf("antigravity keyring push failed: %+v, %v", applied, err)
		}
		if f.keyring.entries["gemini:antigravity"] != cockpitShort || string(readAccountFixture(t, paths.StandaloneAuth)) != cockpitShort {
			t.Fatal("antigravity push did not update keyring and existing standalone file")
		}
		// Rollback must restore exact original keyring entry and standalone file bytes.
		rolledBack, err := f.engine.Rollback(ctx, p, applied.BackupID, "")
		if err != nil || !rolledBack.RolledBack || rolledBack.State.Email != "alice@example.test" || f.keyring.entries["gemini:antigravity"] != originalKeyring || string(readAccountFixture(t, paths.StandaloneAuth)) != originalStandalone {
			t.Fatalf("antigravity keyring rollback failed: %+v, %v", rolledBack, err)
		}
		// Clear removes keyring entry + standalone file, and rollback restores both.
		cleared, err := f.engine.Clear(ctx, p, nil, "")
		if err != nil || !cleared.Cleared || f.keyring.entries["gemini:antigravity"] != "" {
			t.Fatalf("antigravity keyring clear failed: %+v, %v", cleared, err)
		}
		assertAccountAbsent(t, paths.StandaloneAuth)
		if _, err := f.engine.Rollback(ctx, p, cleared.BackupID, ""); err != nil || f.keyring.entries["gemini:antigravity"] != originalKeyring {
			t.Fatalf("antigravity clear rollback did not restore keyring: %v", err)
		}
	})
}

func TestAccountSyncCanonicalHashValidationAndPrivateBackups(t *testing.T) {
	a := accountTestPayload("codex", "codex_auth_json_v1", "oauth_session", `{"z": [1, {"b":2,"a":1}], "tokens":{"refresh_token":"fixture"}}`, "")
	b := accountTestPayload("codex", "codex_auth_json_v1", "oauth_session", " { \n \"tokens\": {\"refresh_token\":\"fixture\"}, \"z\":[1,{\"a\":1,\"b\":2}] } ", "")
	hashA, err := a.PayloadHash()
	hashB, errB := b.PayloadHash()
	if err != nil || errB != nil || hashA != hashB || !syncValidHash(hashA) {
		t.Fatal("rawJson normalization is not deterministic")
	}
	a = AccountPayloadEnvelope{Version: 1, Vendor: "pi", Format: "pi_auth_providers_v1", AuthKind: "provider_bundle", Providers: map[string]json.RawMessage{"p": json.RawMessage(`{"z":1,"a":{"b":2,"a":1}}`)}}
	b = a
	b.Providers = map[string]json.RawMessage{"p": json.RawMessage(" { \"a\": {\"a\":1,\"b\":2}, \"z\": 1 } ")}
	hashA, _ = a.PayloadHash()
	hashB, _ = b.PayloadHash()
	if hashA != hashB || string(a.Providers["p"]) != `{"z":1,"a":{"b":2,"a":1}}` {
		t.Fatal("providers normalization changed caller input or hash")
	}
	f := newAccountSyncFixture(t)
	p := HarnessConfig{ID: "codex"}
	paths, _ := f.engine.resolve(p)
	const original = "{ \"OPENAI_API_KEY\": \"original-secret\", \"unknown\": true }\n"
	writeAccountFixture(t, paths.Auth, original)
	valid := accountTestPayload("codex", "codex_api_key_v1", "api_key", "", "replacement-secret")
	for _, invalid := range []AccountPayloadEnvelope{
		{Version: 2, Vendor: "codex", Format: valid.Format, AuthKind: "api_key", Token: "secret"},
		{Version: 1, Vendor: "claude", Format: "claude_api_key_v1", AuthKind: "api_key", Token: "secret"},
		{Version: 1, Vendor: "codex", Format: "unknown", AuthKind: "api_key", Token: "secret"},
		{Version: 1, Vendor: "codex", Format: valid.Format, AuthKind: "api_key", Token: "x\x00secret"},
		{Version: 1, Vendor: "codex", Format: "codex_auth_json_v1", AuthKind: "oauth_session", RawJSON: json.RawMessage(`[]`)},
		{Version: 1, Vendor: "codex", Format: valid.Format, AuthKind: "api_key", Token: strings.Repeat("x", accountPayloadMaxBytes)},
	} {
		if _, err := f.engine.Apply(context.Background(), p, invalid, nil, ""); err == nil {
			t.Fatal("accepted invalid account payload")
		}
		if string(readAccountFixture(t, paths.Auth)) != original {
			t.Fatal("invalid payload changed native auth")
		}
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.engine.Apply(canceled, p, valid, nil, ""); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled push proceeded", err)
	}
	result, err := f.engine.Apply(context.Background(), p, valid, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	backupPath := filepath.Join(f.engine.dir, "backups", result.BackupID+".json")
	assertAccountPrivate(t, backupPath)
	if runtime.GOOS != "windows" {
		info, err := os.Stat(f.engine.dir)
		if err != nil || info.Mode().Perm() != 0700 {
			t.Fatal("account state directory is not private", err)
		}
	}
	if _, err := f.engine.Rollback(context.Background(), HarnessConfig{ID: "claude"}, result.BackupID, ""); err == nil {
		t.Fatal("cross-Harness rollback accepted")
	}
	for _, invalid := range []string{"../backup", "acctbak_../../bad", "missing", "acctbak_missing"} {
		if _, err := f.engine.Rollback(context.Background(), p, invalid, ""); err == nil {
			t.Fatal("invalid/missing backup accepted")
		}
	}
	old := time.Now().Add(-8 * 24 * time.Hour)
	if err := os.Chtimes(backupPath, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := f.engine.Clear(context.Background(), p, nil, ""); err != nil {
		t.Fatal(err)
	}
	assertAccountAbsent(t, backupPath)
	if _, err := f.engine.Rollback(context.Background(), p, result.BackupID, ""); err == nil {
		t.Fatal("expired/pruned backup restored")
	}
}

func TestAccountSyncRejectsSymlinkTargetsAndManagedEnvironment(t *testing.T) {
	f := newAccountSyncFixture(t)
	p := HarnessConfig{ID: "codex"}
	paths, _ := f.engine.resolve(p)
	if err := os.MkdirAll(filepath.Dir(paths.Auth), 0700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "unrelated.json")
	writeAccountFixture(t, outside, `{"unrelated":true}`)
	if err := os.Symlink(outside, paths.Auth); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	payload := accountTestPayload("codex", "codex_api_key_v1", "api_key", "", "fixture-secret")
	if _, err := f.engine.Apply(context.Background(), p, payload, nil, ""); err == nil {
		t.Fatal("push followed a credential symlink")
	}
	if _, err := f.engine.Clear(context.Background(), p, nil, ""); err == nil {
		t.Fatal("clear followed a credential symlink")
	}
	if string(readAccountFixture(t, outside)) != `{"unrelated":true}` {
		t.Fatal("symlink target was modified")
	}
}

func TestAccountSyncManagedEnvironmentValidation(t *testing.T) {
	f := newAccountSyncFixture(t)
	profile := HarnessConfig{ID: "copilot"}
	for _, invalid := range []string{`{"PATH":"untrusted"}`, `null`, `{broken`, `{"COPILOT_GITHUB_TOKEN":""}`, `{"COPILOT_GITHUB_TOKEN":"bad\u0000value"}`} {
		writeAccountFixture(t, f.engine.envPath(profile.ID), invalid)
		if _, err := f.engine.ManagedEnv(profile.ID); err == nil {
			t.Fatal("invalid managed account environment was accepted")
		}
		profile.accountEnv = func() (map[string]string, error) { return f.engine.ManagedEnv(profile.ID) }
		if wire, err := StartWire(profile, f.home, nil, nil); err == nil || wire != nil || !strings.Contains(err.Error(), "load managed account environment") {
			t.Fatal("Harness launch did not fail explicitly on invalid managed credentials")
		}
	}
	for _, invalid := range []string{"../copilot", ".", "..", "nested/copilot"} {
		if _, err := f.engine.ManagedEnv(invalid); err == nil {
			t.Fatal("managed environment accepted an unsafe Harness identity")
		}
	}
}

func TestAccountSyncManagedWirePeer(t *testing.T) {
	if os.Args[len(os.Args)-1] != "account-managed-env-peer" {
		return
	}
	value := os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")
	raw, err := os.ReadFile(value)
	if err != nil || os.Getenv("AGY_ADC_AUTH") != "true" || !strings.Contains(string(raw), "managed-adc-wire-secret") || os.Getenv("COPILOT_GITHUB_TOKEN") != "true-managed-overlapping-secret" || os.Getenv("ANTHROPIC_API_KEY") != "short" {
		fmt.Fprintln(os.Stderr, "managed ADC injection failed")
		os.Exit(5)
	}
	fmt.Fprintln(os.Stderr, "managed environment loaded: "+value+" "+os.Getenv("COPILOT_GITHUB_TOKEN")+" "+os.Getenv("ANTHROPIC_API_KEY"))
	scan := bufio.NewScanner(os.Stdin)
	for scan.Scan() {
	}
	os.Exit(0)
}

func TestAccountSyncManagedWireInjectionRedactionAndFingerprint(t *testing.T) {
	f := newAccountSyncFixture(t)
	profile := HarnessConfig{ID: "antigravity"}
	payload := accountTestPayload("antigravity", "antigravity_adc_v1", "service_credentials", `{"type":"authorized_user","refresh_token":"managed-adc-wire-secret"}`, "")
	if _, err := f.engine.Apply(context.Background(), profile, payload, nil, ""); err != nil {
		t.Fatal(err)
	}
	// The peer also checks that even a short managed secret is redacted and
	// overrides a conflicting inherited value.
	env, _ := f.engine.ManagedEnv(profile.ID)
	env["COPILOT_GITHUB_TOKEN"], env["ANTHROPIC_API_KEY"] = "true-managed-overlapping-secret", "short"
	raw, _ := json.Marshal(env)
	writeAccountFixture(t, f.engine.envPath(profile.ID), string(raw))
	t.Setenv("COPILOT_GITHUB_TOKEN", "host-github-secret")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "host-adc-path")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	profile.Command, profile.Protocol, profile.Args = exe, "acp", []string{"-test.run=^TestAccountSyncManagedWirePeer$", "--", "account-managed-env-peer"}
	before := profileFingerprint(profile)
	r := &Runtime{accounts: f.engine, store: &Store{path: filepath.Join(t.TempDir(), "state.json")}}
	profile = r.withAccountEnv(profile)
	if profileFingerprint(profile) != before {
		t.Fatal("managed credentials changed the profile fingerprint")
	}
	configJSON, err := json.Marshal(profile)
	if err != nil || strings.Contains(string(configJSON), "managed-adc") || strings.Contains(string(configJSON), "short") {
		t.Fatal("managed environment leaked into serialized Harness configuration", err)
	}
	wire, err := StartWire(profile, f.home, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		wire.diagnosticMu.Lock()
		ready := strings.Contains(wire.diagnostic, "managed environment loaded")
		wire.diagnosticMu.Unlock()
		if ready {
			break
		}
		select {
		case <-wire.Done():
			t.Fatal(wire.diagnosticError(errors.New("peer exited before verifying injected environment")))
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("peer did not verify managed environment")
		}
		time.Sleep(10 * time.Millisecond)
	}
	err = wire.diagnosticError(context.DeadlineExceeded)
	if strings.Contains(err.Error(), env["GOOGLE_APPLICATION_CREDENTIALS"]) || strings.Contains(err.Error(), "short") || strings.Contains(err.Error(), "managed-overlapping-secret") || !strings.Contains(err.Error(), "[redacted]") {
		t.Fatal("managed environment escaped stderr redaction")
	}
	if err := wire.Close(); err != nil {
		t.Fatal(err)
	}
	clear, err := f.engine.Clear(context.Background(), HarnessConfig{ID: "antigravity"}, nil, "")
	if err != nil || !clear.Cleared {
		t.Fatal(err)
	}
	loaded, err := profile.accountEnv()
	if err != nil || len(loaded) != 0 {
		t.Fatal("runtime loader retained cleared credentials", err)
	}
}

func runAccountSyncCommand(t *testing.T, r *Runtime, id, action string, fields map[string]any) (Command, map[string]any, AccountSyncResult) {
	t.Helper()
	payload := map[string]any{"operationId": "acctop_" + id, "action": action, "harnessId": "copilot"}
	for key, value := range fields {
		payload[key] = value
	}
	command := Command{ID: "command_" + id, MachineID: "fixture-machine", Type: "account_sync", Payload: payload}
	if err := r.dispatch(command); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		r.store.mu.Lock()
		record := r.store.data.Commands[command.ID]
		r.store.mu.Unlock()
		if record.Complete {
			raw, err := json.Marshal(record.Result["accountSyncResult"])
			if err != nil {
				t.Fatal(err)
			}
			var result AccountSyncResult
			if json.Unmarshal(raw, &result) != nil {
				t.Fatal("account sync worker did not return typed public metadata")
			}
			return command, record.Result, result
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("account sync worker did not complete")
	return Command{}, nil, AccountSyncResult{}
}

func TestAccountSyncRuntimePayloadHTTPAndSecretFreeACKs(t *testing.T) {
	const secret = "fixture-account-secret-never-in-state-or-acks"
	payload := accountTestPayload("copilot", "copilot_token_v1", "api_key", "", secret)
	hash, _ := payload.PayloadHash()
	var mu sync.Mutex
	var gets, uploads, acks int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer fixture-node-token" {
			t.Error("payload endpoint did not use the enrolled Node Bearer token")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case request.URL.Path == "/api/v1/machines/fixture-machine/account-sync/acctop_push/payload":
			if request.Method != http.MethodGet {
				t.Error("push did not GET its payload")
			}
			mu.Lock()
			gets++
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"payload": payload, "accountId": "resource_fixture", "accountVersion": 2})
		case request.URL.Path == "/api/v1/machines/fixture-machine/account-sync/acctop_pull/payload":
			if request.Method != http.MethodPost {
				t.Error("pull did not POST its payload")
			}
			var body struct {
				Payload AccountPayloadEnvelope `json:"payload"`
				State   MachineAccountState    `json:"state"`
			}
			if json.NewDecoder(request.Body).Decode(&body) != nil || body.Payload.Token != secret || body.State.LocalPayloadHash != hash || body.State.Vendor != "copilot" {
				t.Error("payload upload lost credentials or public account metadata")
			}
			public, _ := json.Marshal(body.State)
			if bytes.Contains(public, []byte(secret)) {
				t.Error("raw credential leaked into uploaded public state")
			}
			mu.Lock()
			uploads++
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "accountId": "resource_pulled", "accountVersion": 3, "payloadHash": hash})
		case request.URL.Path == "/api/v1/machines/fixture-machine/account-sync/acctop_failed/payload":
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": "RESOURCE_CHANGED", "message": "upstream accidentally echoed " + secret}})
		case strings.HasPrefix(request.URL.Path, "/api/v1/machines/fixture-machine/commands/") && strings.HasSuffix(request.URL.Path, "/result"):
			body, _ := io.ReadAll(request.Body)
			var ack map[string]any
			if err := json.Unmarshal(body, &ack); err != nil {
				t.Error(err)
			}
			_, hasResult := ack["accountSyncResult"]
			if bytes.Contains(body, []byte(secret)) || hasResult != boolValue(ack, "ok") {
				t.Error("command ACK exposed secret material or had unexpected account metadata")
			}
			mu.Lock()
			acks++
			mu.Unlock()
			_, _ = io.WriteString(w, `{"ok":true}`)
		default:
			t.Errorf("unexpected account sync route: %s %s", request.Method, request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	f := newAccountSyncFixture(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	profile := HarnessConfig{ID: "copilot", Name: "Fixture Copilot", Command: exe, Protocol: "acp"}
	cfg := Config{ControllerURL: server.URL, Name: "Account sync fixture", Capacity: 1, Roots: []string{f.home}, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}
	r, err := NewRuntime(cfg, filepath.Join(t.TempDir(), "node-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.store.Enroll("fixture-machine", "fixture-node-token"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx, r.accounts = ctx, f.engine
	t.Cleanup(func() { cancel(); r.wg.Wait(); _ = r.store.Close() })
	if !boolValue(r.machinePayload(), "accountSync") {
		t.Fatal("Node did not advertise account sync")
	}
	_, ack, inspected := runAccountSyncCommand(t, r, "inspect", "inspect", nil)
	if !boolValue(ack, "ok") || inspected.State.Status != "signed_out" {
		t.Fatal("sessionless account inspection failed")
	}
	command, ack, pushed := runAccountSyncCommand(t, r, "push", "push", map[string]any{"accountId": "resource_fixture", "accountVersion": 2})
	if !boolValue(ack, "ok") || !pushed.Applied || pushed.AccountID != "resource_fixture" || pushed.AccountVersion != 2 || pushed.State.LocalPayloadHash != hash {
		t.Fatalf("push command result: %+v", ack)
	}
	r.mu.Lock()
	serial := r.queues["#account-sync"] != nil
	version := r.catalogVersions[catalogVersionKey(profile)]
	r.mu.Unlock()
	if !serial || version == 0 {
		t.Fatal("account mutation did not use its dedicated queue or invalidate the catalog")
	}
	_, ack, pulled := runAccountSyncCommand(t, r, "pull", "pull", nil)
	if !boolValue(ack, "ok") || pulled.AccountID != "resource_pulled" || pulled.AccountVersion != 3 {
		t.Fatal("pull command did not return upload metadata")
	}
	_, ack, rolledBack := runAccountSyncCommand(t, r, "rollback", "rollback", map[string]any{"backupId": pushed.BackupID})
	if !boolValue(ack, "ok") || !rolledBack.RolledBack || rolledBack.State.Status != "signed_out" {
		t.Fatal("rollback command failed")
	}
	_, ack, cleared := runAccountSyncCommand(t, r, "clear", "clear", nil)
	if !boolValue(ack, "ok") || !cleared.Cleared {
		t.Fatal("clear command failed")
	}
	_, ack, _ = runAccountSyncCommand(t, r, "failed", "push", nil)
	if len(ack) != 2 || ack["ok"] != false || stringValue(ack, "error") == "" || strings.Contains(stringValue(ack, "error"), secret) {
		t.Fatal("credential endpoint failure was not safely ACKed")
	}
	_, ack, _ = runAccountSyncCommand(t, r, "inline-secret", "push", map[string]any{"payload": map[string]string{"token": secret}})
	if boolValue(ack, "ok") {
		t.Fatal("command accepted inline credential fields")
	}
	command.SessionID = "not-sessionless"
	if err := r.dispatch(command); err == nil {
		t.Fatal("account sync accepted a session command")
	}
	command.SessionID = ""
	if err := r.dispatch(command); err != nil {
		t.Fatal(err)
	}
	for {
		sent, err := r.client.FlushOne(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !sent {
			break
		}
	}
	mu.Lock()
	gotGets, gotUploads, gotACKs := gets, uploads, acks
	mu.Unlock()
	if gotGets != 1 || gotUploads != 1 || gotACKs != 7 {
		t.Fatalf("unexpected endpoint counts (or replay reran credentials): GET %d POST %d ACK %d", gotGets, gotUploads, gotACKs)
	}
	if bytes.Contains(readAccountFixture(t, r.store.path), []byte(secret)) {
		t.Fatal("account credentials leaked into durable Node state")
	}
}

func TestAccountSyncVendorResolutionAndUnsupportedHarness(t *testing.T) {
	for _, test := range []struct {
		profile HarnessConfig
		vendor  string
	}{
		{HarnessConfig{ID: "custom", Protocol: "codex-app-server", Command: "pi"}, "codex"},
		{HarnessConfig{ID: "custom", Protocol: "pi-rpc", Command: "codex"}, "pi"},
		{HarnessConfig{Command: `C:\bin\AGY.CMD`}, "antigravity"},
		{HarnessConfig{Command: "/usr/bin/claude-agent-acp"}, "claude"},
		{HarnessConfig{Command: "OpenCode.exe"}, "opencode"},
		{HarnessConfig{Command: "copilot.bat"}, "copilot"},
		{HarnessConfig{ID: "qwen", Command: "custom-wrapper"}, "qwen"},
		{HarnessConfig{ID: "unsupported", Command: "custom-wrapper"}, ""},
	} {
		if got := accountVendor(test.profile); got != test.vendor {
			t.Errorf("vendor %q: got %q want %q", test.profile.Command, got, test.vendor)
		}
	}
	f := newAccountSyncFixture(t)
	state, err := f.engine.Inspect(context.Background(), HarnessConfig{ID: "unsupported"}, "")
	if err != nil || state.Status != "unavailable" || state.Capabilities.CanPush || state.Capabilities.CanPull {
		t.Fatal("unsupported custom Harness did not report bounded capabilities", err)
	}
}

func TestAccountSyncNativeDefaultAndEnvironmentPaths(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	engine, err := NewAccountSync(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	engine.getenv = func(key string) string { return env[key] }
	for _, test := range []struct {
		vendor, variable, relative, filename string
	}{
		{"codex", "CODEX_HOME", filepath.Join(".codex"), "auth.json"},
		{"pi", "PI_CODING_AGENT_DIR", filepath.Join(".pi", "agent"), "auth.json"},
		{"opencode", "XDG_DATA_HOME", filepath.Join(".local", "share", "opencode"), "auth.json"},
		{"claude", "CLAUDE_CONFIG_DIR", ".claude", ".credentials.json"},
		{"qwen", "", ".qwen", "oauth_creds.json"},
		{"copilot", "COPILOT_HOME", ".copilot", "config.json"},
		{"antigravity", "", filepath.Join(".gemini", "antigravity-cli"), "antigravity-oauth-token"},
	} {
		p := HarnessConfig{ID: test.vendor}
		paths, err := engine.nativePaths(p)
		if err != nil || paths.Auth != filepath.Join(home, test.relative, test.filename) {
			t.Fatalf("%s default native path: %s, %v", test.vendor, paths.Auth, err)
		}
		if test.variable != "" {
			env[test.variable] = filepath.Join(home, "override", test.vendor)
			paths, err := engine.nativePaths(p)
			expected := filepath.Join(env[test.variable], test.filename)
			if test.vendor == "opencode" {
				expected = filepath.Join(env[test.variable], "opencode", test.filename)
			}
			if err != nil || paths.Auth != expected {
				t.Fatalf("%s configured native path: %s, %v", test.vendor, paths.Auth, err)
			}
			delete(env, test.variable)
		}
	}
	env["GOOGLE_APPLICATION_CREDENTIALS"] = filepath.Join(home, "explicit-adc.json")
	paths, err := engine.nativePaths(HarnessConfig{ID: "antigravity"})
	if err != nil || paths.HostADC != env["GOOGLE_APPLICATION_CREDENTIALS"] {
		t.Fatal("explicit host ADC path was ignored", err)
	}
	if runtime.GOOS == "windows" {
		env["LOCALAPPDATA"] = filepath.Join(home, "AppData", "Local")
		fallback := filepath.Join(env["LOCALAPPDATA"], "opencode", "auth.json")
		writeAccountFixture(t, fallback, `{}`)
		paths, err := engine.nativePaths(HarnessConfig{ID: "opencode"})
		if err != nil || paths.Auth != fallback {
			t.Fatal("OpenCode did not select its existing Windows fallback path", err)
		}
		primary := filepath.Join(home, ".local", "share", "opencode", "auth.json")
		writeAccountFixture(t, primary, `{}`)
		paths, err = engine.nativePaths(HarnessConfig{ID: "opencode"})
		if err != nil || paths.Auth != primary {
			t.Fatal("OpenCode preferred the fallback over an existing primary file", err)
		}
	}
}

func TestAccountSyncFailureRestoresExactBytesAndCaptureDoesNotHideExternalDrift(t *testing.T) {
	f := newAccountSyncFixture(t)
	p := HarnessConfig{ID: "codex"}
	paths, _ := f.engine.resolve(p)
	const original = "{ \"OPENAI_API_KEY\": \"original-secret\", \"future\": true }\n"
	const managed = "{ \"OPENAI_API_KEY\": \"managed-original-secret\" }\n"
	writeAccountFixture(t, paths.Auth, original)
	writeAccountFixture(t, f.engine.envPath(p.ID), managed)
	resolver := f.engine.resolve
	calls := 0
	f.engine.resolve = func(profile HarnessConfig) (accountSyncPaths, error) {
		calls++
		if calls == 2 {
			return accountSyncPaths{}, errors.New("injected verification failure")
		}
		return resolver(profile)
	}
	payload := accountTestPayload("codex", "codex_api_key_v1", "api_key", "", "replacement-secret")
	result, err := f.engine.Apply(context.Background(), p, payload, nil, "")
	if err == nil || result.BackupID == "" || result.Applied {
		t.Fatal("failed post-apply inspection was reported as successful")
	}
	if string(readAccountFixture(t, paths.Auth)) != original || string(readAccountFixture(t, f.engine.envPath(p.ID))) != managed {
		t.Fatal("failed verification did not restore the exact original files")
	}
	assertAccountAbsent(t, f.engine.payloadStatePath(p.ID))
	f.engine.resolve = resolver
	captured, err := f.engine.Capture(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	writeAccountFixture(t, paths.Auth, `{"OPENAI_API_KEY":"externally-rotated-secret","future":true}`)
	if err := f.engine.RecordCapturedPayload(p, captured); err != nil {
		t.Fatal(err)
	}
	state, err := f.engine.Inspect(context.Background(), p, "")
	oldHash, _ := captured.PayloadHash()
	if err != nil || state.LocalPayloadHash == oldHash {
		t.Fatal("post-capture bookkeeping hid a concurrent native credential change", err)
	}
}

func TestAccountSyncAntigravityQuota(t *testing.T) {
	now := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)
	tokenJSON := `{"token":{"access_token":"ya29.test-secret-access","refresh_token":"1//test-refresh","token_type":"Bearer","expiry":"2026-12-01T03:00:00Z"},"auth_method":"consumer","id_token_email":"quota@example.test"}`

	t.Run("retrieveUserQuotaSummary_returns_four_bars_weekly_and_5h", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		f.keyring.available = true
		f.keyring.entries["gemini:antigravity"] = tokenJSON
		f.engine.now = func() time.Time { return now }
		f.engine.inspectAntigravity = f.engine.inspectAntigravityQuota

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer ya29.test-secret-access" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			if r.Header.Get("User-Agent") != antigravityQuotaUserAgent {
				http.Error(w, "unexpected user-agent", http.StatusBadRequest)
				return
			}
			switch r.URL.Path {
			case "/v1internal:loadCodeAssist":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"cloudaicompanionProject": "proj-123",
					"currentTier":             map[string]string{"id": "free-tier", "name": "Antigravity"},
					"paidTier":                map[string]string{"id": "g1-pro-tier", "name": "Google AI Pro"},
				})
			case "/v1internal:retrieveUserQuotaSummary":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"groups": []map[string]any{
						{
							"displayName": "Gemini Models",
							"buckets": []map[string]any{
								{"bucketId": "gemini-weekly", "window": "weekly", "remainingFraction": 0.287, "resetTime": "2026-12-07T03:07:28Z"},
								{"bucketId": "gemini-5h", "window": "5h", "remainingFraction": 1.0, "resetTime": "2026-12-01T07:00:00Z"},
							},
						},
						{
							"displayName": "Claude and GPT models",
							"buckets": []map[string]any{
								{"bucketId": "3p-weekly", "window": "weekly", "remainingFraction": 1.0},
								{"bucketId": "3p-5h", "window": "5h", "remainingFraction": 0.85},
							},
						},
					},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()
		f.engine.antigravityQuotaBaseURL = srv.URL
		f.engine.antigravityQuotaHTTP = srv.Client()

		state, err := f.engine.Inspect(context.Background(), HarnessConfig{ID: "antigravity"}, "")
		if err != nil {
			t.Fatal(err)
		}
		if !state.Capabilities.CanInspectQuota || state.QuotaStatus != "available" || state.Plan != "Google AI Pro" || state.Email != "quota@example.test" {
			t.Fatalf("unexpected quota state: %+v", state)
		}
		if len(state.Quotas) != 4 {
			t.Fatalf("expected 4 quota bars (2 weekly + 2 5h), got %+v", state.Quotas)
		}
		if state.Quotas[0].ID != "antigravity:gemini-5h" || state.Quotas[0].Name != "Gemini" || state.Quotas[0].WindowMinutes != 300 || state.Quotas[0].UsedPercent != 0 {
			t.Fatalf("unexpected gemini 5h: %+v", state.Quotas[0])
		}
		if state.Quotas[1].ID != "antigravity:gemini-weekly" || state.Quotas[1].Name != "Gemini" || state.Quotas[1].WindowMinutes != 10080 || state.Quotas[1].UsedPercent != 71.3 {
			t.Fatalf("unexpected gemini weekly: %+v", state.Quotas[1])
		}
		if state.Quotas[2].ID != "antigravity:3p-5h" || state.Quotas[2].Name != "Claude / GPT" || state.Quotas[2].WindowMinutes != 300 || state.Quotas[2].UsedPercent != 15 {
			t.Fatalf("unexpected 3p 5h: %+v", state.Quotas[2])
		}
		if state.Quotas[3].ID != "antigravity:3p-weekly" || state.Quotas[3].Name != "Claude / GPT" || state.Quotas[3].WindowMinutes != 10080 || state.Quotas[3].UsedPercent != 0 || state.Quotas[3].ResetsAt == "" {
			t.Fatalf("unexpected 3p weekly: %+v", state.Quotas[3])
		}

		// Routine access_token refresh with same refresh_token should not trigger false drift.
		captured, err := f.engine.Capture(context.Background(), HarnessConfig{ID: "antigravity"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.engine.RecordCapturedPayload(HarnessConfig{ID: "antigravity"}, captured); err != nil {
			t.Fatal(err)
		}
		expectedHash, _ := captured.PayloadHash()
		f.keyring.entries["gemini:antigravity"] = `{"token":{"access_token":"ya29.rotated-access","refresh_token":"1//test-refresh","token_type":"Bearer","expiry":"2026-12-01T04:00:00Z"},"auth_method":"consumer","id_token_email":"quota@example.test"}`
		f.engine.inspectAntigravity = nil
		afterRefresh, err := f.engine.Inspect(context.Background(), HarnessConfig{ID: "antigravity"}, "")
		if err != nil || afterRefresh.LocalPayloadHash != expectedHash {
			t.Fatalf("routine access_token rotation caused false drift: got=%s want=%s err=%v", afterRefresh.LocalPayloadHash, expectedHash, err)
		}
		// Switching to a different refresh_token must still report drift.
		f.keyring.entries["gemini:antigravity"] = `{"token":{"access_token":"ya29.other","refresh_token":"1//different-account","token_type":"Bearer"},"auth_method":"consumer","id_token_email":"other@example.test"}`
		afterSwitch, err := f.engine.Inspect(context.Background(), HarnessConfig{ID: "antigravity"}, "")
		if err != nil || afterSwitch.LocalPayloadHash == expectedHash {
			t.Fatalf("switching account refresh_token failed to report drift: %v", err)
		}
	})

	t.Run("retrieveUserQuota_fallback_merges_shared_pools", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		f.keyring.available = true
		f.keyring.entries["gemini:antigravity"] = tokenJSON
		f.engine.now = func() time.Time { return now }
		f.engine.inspectAntigravity = f.engine.inspectAntigravityQuota

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer ya29.test-secret-access" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			switch r.URL.Path {
			case "/v1internal:loadCodeAssist":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"cloudaicompanionProject": "proj-123",
					"currentTier":             map[string]string{"id": "free-tier", "name": "Antigravity"},
					"paidTier":                map[string]string{"id": "g1-pro-tier", "name": "Google AI Pro"},
				})
			case "/v1internal:retrieveUserQuotaSummary":
				http.NotFound(w, r)
			case "/v1internal:retrieveUserQuota":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"buckets": []map[string]any{
						{"modelId": "gemini-3-flash", "remainingFraction": 0.581, "resetTime": "2026-12-01T04:30:00Z"},
						{"modelId": "gemini-3.5-flash-lite", "remainingFraction": 0.581, "resetTime": "2026-12-01T04:30:00Z"},
						{"modelId": "claude-opus-5-5-high", "remainingFraction": 1.0, "resetTime": "2026-12-01T07:00:00Z"},
						{"modelId": "gpt-oss-120b-medium", "remainingFraction": 1.0, "resetTime": "2026-12-01T07:00:00Z"},
						{"modelId": "tab_flash_lite_preview", "remainingFraction": 1.0},
					},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()
		f.engine.antigravityQuotaBaseURL = srv.URL
		f.engine.antigravityQuotaHTTP = srv.Client()

		state, err := f.engine.Inspect(context.Background(), HarnessConfig{ID: "antigravity"}, "")
		if err != nil {
			t.Fatal(err)
		}
		if len(state.Quotas) != 2 || state.Quotas[0].Name != "Gemini" || state.Quotas[1].Name != "Claude / GPT" {
			t.Fatalf("unexpected fallback quotas: %+v", state.Quotas)
		}
	})

	t.Run("fetchAvailableModels_fallback_splits_pro_and_flash", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		f.keyring.available = true
		f.keyring.entries["gemini:antigravity"] = tokenJSON
		f.engine.now = func() time.Time { return now }
		f.engine.inspectAntigravity = f.engine.inspectAntigravityQuota

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1internal:loadCodeAssist":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"cloudaicompanionProject": map[string]string{"id": "proj-obj"},
					"currentTier":             map[string]string{"name": "Free"},
				})
			case "/v1internal:retrieveUserQuota":
				http.NotFound(w, r)
			case "/v1internal:fetchAvailableModels":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"models": map[string]any{
						"gemini-2.5-pro":   map[string]any{"quotaInfo": map[string]any{"remainingFraction": 0.4, "resetTime": "2026-12-06T02:00:00Z"}},
						"gemini-3-flash":   map[string]any{"quotaInfo": map[string]any{"remainingFraction": 0.8, "resetTime": "2026-12-01T05:00:00Z"}},
						"chat_internal_1":  map[string]any{"isInternal": true, "quotaInfo": map[string]any{"remainingFraction": 0.0, "resetTime": "2026-12-01T05:00:00Z"}},
					},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()
		f.engine.antigravityQuotaBaseURL = srv.URL
		f.engine.antigravityQuotaHTTP = srv.Client()

		state, err := f.engine.Inspect(context.Background(), HarnessConfig{ID: "antigravity"}, "")
		if err != nil {
			t.Fatal(err)
		}
		if state.QuotaStatus != "available" || state.Plan != "Free" || len(state.Quotas) != 2 {
			t.Fatalf("expected 2 split gemini quotas, got %+v", state)
		}
		if state.Quotas[0].Name != "Gemini Pro" || state.Quotas[0].UsedPercent != 60 || state.Quotas[0].WindowMinutes != 10080 {
			t.Fatalf("unexpected gemini pro quota: %+v", state.Quotas[0])
		}
		if state.Quotas[1].Name != "Gemini Flash" || state.Quotas[1].UsedPercent != 20 || state.Quotas[1].WindowMinutes != 300 {
			t.Fatalf("unexpected gemini flash quota: %+v", state.Quotas[1])
		}
	})

	t.Run("upstream_error_degrades_softly_without_secret_leak", func(t *testing.T) {
		f := newAccountSyncFixture(t)
		f.keyring.available = true
		f.keyring.entries["gemini:antigravity"] = tokenJSON
		f.engine.now = func() time.Time { return now }
		f.engine.inspectAntigravity = f.engine.inspectAntigravityQuota

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "upstream failure with ya29.test-secret-access", http.StatusBadGateway)
		}))
		defer srv.Close()
		f.engine.antigravityQuotaBaseURL = srv.URL
		f.engine.antigravityQuotaHTTP = srv.Client()

		state, err := f.engine.Inspect(context.Background(), HarnessConfig{ID: "antigravity"}, "")
		if err != nil {
			t.Fatal(err)
		}
		if state.Status != "authenticated" || !state.Capabilities.CanPull || state.QuotaStatus != "unavailable" || len(state.Warnings) == 0 {
			t.Fatalf("expected soft unavailable degradation, got %+v", state)
		}
		for _, w := range state.Warnings {
			if strings.Contains(w, "ya29.test-secret-access") || strings.Contains(w, "1//test-refresh") {
				t.Fatalf("secret leaked in warning: %q", w)
			}
		}
	})
}

func TestAntigravityMultiLineOAuthTokenPush(t *testing.T) {
	f := newAccountSyncFixture(t)
	prettyToken := "{\n  \"token\": {\n    \"access_token\": \"ya29.multiline-test\",\n    \"refresh_token\": \"1//multiline-refresh\",\n    \"expiry\": \"2030-01-01T00:00:00Z\"\n  },\n  \"email\": \"dev@example.com\"\n}\n"
	res, err := f.engine.Apply(context.Background(), HarnessConfig{ID: "antigravity", Command: "agy", Protocol: "acp"}, AccountPayloadEnvelope{
		Version:  1,
		Vendor:   "antigravity",
		AuthKind: "oauth_session",
		Format:   "antigravity_oauth_token_v1",
		Token:    prettyToken,
	}, nil, "")
	if err != nil {
		t.Fatalf("expected multi-line manual Antigravity OAuth JSON to apply cleanly, got: %v", err)
	}
	if !res.Applied || res.State == nil || res.State.Status != "authenticated" || res.State.Email != "dev@example.com" {
		t.Fatalf("unexpected apply result: %+v", res)
	}
}
