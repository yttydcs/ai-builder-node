package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
)

func mcpSyncFixture(t *testing.T, vendor string) (*ResourceSync, HarnessConfig, string) {
	t.Helper()
	s, roots, p := syncFixture(t)
	switch vendor {
	case "codex":
		return s, p, filepath.Join(roots.Codex, "config.toml")
	case "pi":
		p.Protocol, p.Command = "pi-rpc", "pi"
		return s, p, filepath.Join(roots.Pi, "mcp.json")
	case "antigravity":
		p.Protocol, p.Command = "acp", "agy"
		return s, p, filepath.Join(roots.Home, ".gemini", "config", "mcp_config.json")
	}
	t.Fatal("unknown fixture vendor")
	return nil, HarnessConfig{}, ""
}

func mcpSyncPreview(id string, p HarnessConfig, content string) map[string]any {
	m := syncPreview(id, p, content)
	m["targetId"] = syncVendor(p) + "-user-mcp"
	m["resourceKind"] = "json"
	m["filename"] = "mcp.json"
	return m
}

func readMCPNative(t *testing.T, vendor, path string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]any
	if vendor == "codex" {
		_, err = toml.Decode(string(raw), &result)
	} else {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		err = d.Decode(&result)
	}
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestResourceSyncHTTPMCPNativeMergeAndRollback(t *testing.T) {
	t.Setenv("AIB_MEMORY_MCP_TOKEN", "test-environment-secret-never-copy-to-native")
	for _, vendor := range []string{"codex", "pi", "antigravity"} {
		t.Run(vendor, func(t *testing.T) {
			s, p, path := mcpSyncFixture(t, vendor)
			old := `{"future":{"counter":9007199254740993},"mcpServers":{"private":{"command":"private-executable","env":{"TOKEN":"private-native-secret"}}}}`
			if vendor == "codex" {
				old = "future_counter = 9007199254740993\n[mcp_servers.private]\ncommand = \"private-executable\"\n[mcp_servers.private.env]\nTOKEN = \"private-native-secret\"\n"
			}
			if err := syncAtomic(path, []byte(old)); err != nil {
				t.Fatal(err)
			}
			fragment := `{"name":"shared-memory","transport":"http","url":"https://memory.example/mcp","bearerTokenEnvVar":"AIB_MEMORY_MCP_TOKEN"}`
			if vendor == "antigravity" {
				fragment = `{"name":"shared-memory","transport":"http","url":"https://memory.example/mcp"}`
			}
			preview := mcpSyncPreview("mcp-preview", p, fragment)
			view := mustSync(t, s, p, preview)
			if !view.SafeToAutoApply || !view.CanApply || !strings.Contains(strings.Join(view.Warnings, " "), "shared") {
				t.Fatal("new named server did not report safe merge and shared configuration scope")
			}
			assertSyncFile(t, path, old)
			metadata, _ := json.Marshal(view)
			if !bytes.Contains(metadata, []byte(`"safeToAutoApply":true`)) {
				t.Fatal("wire metadata omitted automatic safety")
			}
			if strings.Contains(string(metadata), "private-native-secret") || strings.Contains(string(metadata), "private-executable") || strings.Contains(string(metadata), "memory.example") {
				t.Fatal("MCP preview disclosed content")
			}
			applied := mustSync(t, s, p, syncApply("mcp-apply", "mcp-preview", p, preview, view.CurrentHash))
			if applied.SafeToAutoApply {
				t.Fatal("apply ACK must not publish a preview-only automatic safety flag")
			}
			result := readMCPNative(t, vendor, path)
			written, _ := os.ReadFile(path)
			if bytes.Contains(written, []byte("test-environment-secret-never-copy-to-native")) {
				t.Fatal("MCP synchronization resolved a token instead of preserving its reference")
			}
			serversKey, endpointKey := "mcpServers", "url"
			if vendor == "codex" {
				serversKey = "mcp_servers"
			} else if vendor == "antigravity" {
				endpointKey = "serverUrl"
			}
			entries := result[serversKey].(map[string]any)
			entry := entries["shared-memory"].(map[string]any)
			if entry[endpointKey] != "https://memory.example/mcp" || entries["private"].(map[string]any)["command"] != "private-executable" {
				t.Fatal("MCP merge used the wrong native endpoint or lost an unrelated server")
			}
			if vendor == "codex" {
				if entry["bearer_token_env_var"] != "AIB_MEMORY_MCP_TOKEN" || result["future_counter"] != int64(9007199254740993) {
					t.Fatal("Codex MCP merge lost the environment reference or integer precision")
				}
			} else {
				if result["future"].(map[string]any)["counter"].(json.Number).String() != "9007199254740993" {
					t.Fatal("MCP JSON merge lost unrelated integer precision")
				}
				if vendor != "antigravity" && entry["headers"].(map[string]any)["Authorization"] != "Bearer ${AIB_MEMORY_MCP_TOKEN}" {
					t.Fatal("MCP merge did not preserve the environment expression")
				}
			}
			same := mustSync(t, s, p, mcpSyncPreview("mcp-same", p, fragment))
			if !same.SafeToAutoApply {
				t.Fatal("semantically identical named server was treated as an automatic overwrite")
			}
			mustSync(t, s, p, syncRollback("mcp-rollback", "mcp-apply", p, applied))
			assertSyncFile(t, path, old)
		})
	}
}

func TestResourceSyncHTTPMCPExistingEntryRequiresApprovalAndPreservesFields(t *testing.T) {
	for _, vendor := range []string{"codex", "pi", "antigravity"} {
		t.Run(vendor, func(t *testing.T) {
			s, p, path := mcpSyncFixture(t, vendor)
			key := "url"
			if vendor == "antigravity" {
				key = "serverUrl"
			}
			old := `{"mcpServers":{"shared-memory":{"` + key + `":"https://new.example/mcp","timeout":15,"headers":{"X-Native":"keep-this"}}},"nativeAuth":{"value":"private-native-secret"}}`
			if vendor == "codex" {
				old = "[mcp_servers.shared-memory]\nurl = \"https://new.example/mcp\"\ntimeout = 15\n[mcp_servers.shared-memory.http_headers]\nX-Native = \"keep-this\"\n[unrelated_auth]\nvalue = \"private-native-secret\"\n"
			}
			if err := syncAtomic(path, []byte(old)); err != nil {
				t.Fatal(err)
			}
			fragment := `{"name":"shared-memory","transport":"http","url":"https://new.example/mcp"}`
			preview := mcpSyncPreview("existing-preview", p, fragment)
			view := mustSync(t, s, p, preview)
			if view.SafeToAutoApply {
				t.Fatal("existing unknown named entry allowed a first automatic overwrite")
			}
			mustSync(t, s, p, syncApply("existing-apply", "existing-preview", p, preview, view.CurrentHash))
			raw, _ := os.ReadFile(path)
			for _, preserved := range []string{"keep-this", "private-native-secret", "timeout", "15"} {
				if !bytes.Contains(raw, []byte(preserved)) {
					t.Fatal("MCP merge discarded an unmanaged native field")
				}
			}
		})
	}
}

func TestResourceSyncHTTPMCPRejectsUnsafeOrAmbiguousCloudInput(t *testing.T) {
	for _, fragment := range []string{
		`{"name":"ok","transport":"http","url":"https://example/mcp","command":"execute"}`,
		`{"Name":"ok","transport":"http","url":"https://example/mcp"}`,
		`{"name":"ok","transport":"stdio","url":"https://example/mcp"}`,
		`{"name":"../escape","transport":"http","url":"https://example/mcp"}`,
		`{"name":"ok","transport":"http","url":"https://user:secret@example/mcp"}`,
		`{"name":"ok","transport":"http","url":"https://example/mcp?token=secret"}`,
		`{"name":"ok","transport":"http","url":"https://example/${TOKEN}"}`,
		`{"name":"ok","transport":"http","url":"https://example/mcp#"}`,
		`{"name":"ok","transport":"http","url":"http://example/mcp"}`,
		`{"name":"ok","transport":"http","url":"https://example:999999/mcp"}`,
		`{"name":"ok","transport":"http","url":"https://example:/mcp"}`,
		`{"name":"ok","transport":"http","url":"https://example/mcp","bearerTokenEnvVar":"AI_BUILDER_MEMORY_TOKEN"}`,
		`{"name":"ok","transport":"http","url":"https://example/mcp","bearerTokenEnvVar":"!read-token"}`,
		`{"name":"ok","transport":"http","url":"https://example/mcp","bearerTokenEnvVar":null}`,
		`{"name":"ok","transport":"http","url":"https://example/mcp","name":"duplicate"}`,
		`{"name":"ok","transport":"http","url":"https://example/mcp"} {}`,
	} {
		if _, err := decodeSyncMCP([]byte(fragment), "codex"); err == nil {
			t.Fatalf("unsafe MCP fragment accepted: %s", fragment)
		}
	}
	for _, endpoint := range []string{"http://localhost:24000/mcp", "http://127.0.0.1:24000/mcp", "http://[::1]:24000/mcp"} {
		fragment := `{"name":"local-memory","transport":"http","url":"` + endpoint + `"}`
		if _, err := decodeSyncMCP([]byte(fragment), "codex"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := decodeSyncMCP([]byte(`{"name":"memory","transport":"http","url":"https://example/mcp","bearerTokenEnvVar":"AIB_MEMORY_MCP_TOKEN"}`), "antigravity"); err == nil {
		t.Fatal("unverified Antigravity environment interpolation was accepted")
	}
}

func TestResourceSyncHTTPMCPBearerTokenValidation(t *testing.T) {
	const secret = "validation-secret-never-disclose"
	type tokenCase struct {
		name  string
		token any
	}
	cases := []tokenCase{
		{"empty", ""},
		{"null", nil},
		{"number", 42},
		{"leading-space", " " + secret},
		{"trailing-space", secret + " "},
		{"unicode-space", "\u2003" + secret},
		{"too-long", secret + strings.Repeat("x", 4097)},
	}
	for control := rune(0); control <= 0x7f; control++ {
		if control < 0x20 || control == 0x7f {
			cases = append(cases, tokenCase{fmt.Sprintf("control-%02x", control), secret + string(control) + "suffix"})
		}
	}
	for _, vendor := range []string{"codex", "pi", "antigravity"} {
		t.Run(vendor, func(t *testing.T) {
			s, p, _ := mcpSyncFixture(t, vendor)
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					raw, err := json.Marshal(map[string]any{"name": "memory", "transport": "http", "url": "https://example/mcp", "bearerToken": tc.token})
					if err != nil {
						t.Fatal(err)
					}
					_, err = decodeSyncMCP(raw, vendor)
					if err == nil || strings.Contains(err.Error(), secret) {
						t.Fatal("invalid token was accepted or disclosed by the decoder")
					}
					result, err := s.Handle(context.Background(), p, mcpSyncPreview("invalid-"+tc.name, p, string(raw)))
					if err == nil || strings.Contains(err.Error(), secret) {
						t.Fatal("invalid token was accepted or disclosed by resource sync")
					}
					metadata, _ := json.Marshal(result)
					if bytes.Contains(metadata, []byte(secret)) {
						t.Fatal("rejected token leaked in sync metadata")
					}
				})
			}
			for _, env := range []any{"MEMORY_TOKEN", "", nil} {
				raw, _ := json.Marshal(map[string]any{"name": "memory", "transport": "http", "url": "https://example/mcp", "bearerToken": secret, "bearerTokenEnvVar": env})
				if _, err := decodeSyncMCP(raw, vendor); err == nil || strings.Contains(err.Error(), secret) {
					t.Fatal("mutually exclusive bearer fields were accepted or disclosed")
				}
			}
			invalidUTF8 := []byte(`{"name":"memory","transport":"http","url":"https://example/mcp","bearerToken":"` + secret + string([]byte{0xff}) + `"}`)
			if _, err := decodeSyncMCP(invalidUTF8, vendor); err == nil || strings.Contains(err.Error(), secret) {
				t.Fatal("invalid UTF-8 token was accepted or disclosed")
			}
			for _, token := range []string{secret, strings.Repeat("x", 4096), strings.Repeat("é", 2048), "valid-令牌"} {
				raw, _ := json.Marshal(map[string]any{"name": "memory", "transport": "http", "url": "https://example/mcp", "bearerToken": token})
				config, err := decodeSyncMCP(raw, vendor)
				if err != nil || config.BearerToken != token {
					t.Fatal("valid static token was rejected or changed")
				}
			}
		})
	}
}

func TestResourceSyncHTTPMCPStaticBearerEndpointMoves(t *testing.T) {
	const secret = "move-secret-never-disclose"
	for _, vendor := range []string{"codex", "pi", "antigravity"} {
		t.Run(vendor, func(t *testing.T) {
			headersKey, serversKey, endpointKey := "headers", "mcpServers", "url"
			if vendor == "codex" {
				headersKey, serversKey = "http_headers", "mcp_servers"
			} else if vendor == "antigravity" {
				endpointKey = "serverUrl"
			}
			type moveCase struct {
				name    string
				fields  map[string]any
				allowed bool
			}
			cases := []moveCase{
				{"sole-authorization", map[string]any{headersKey: map[string]any{"Authorization": "Bearer native-secret"}}, true},
				{"extra-header", map[string]any{headersKey: map[string]any{"Authorization": "Bearer native-secret", "X-Native": "keep"}}, false},
				{"wrong-case", map[string]any{headersKey: map[string]any{"authorization": "native-secret"}}, false},
				{"conflicting-case", map[string]any{headersKey: map[string]any{"authorization": "native-secret", "Authorization": "Bearer native-secret"}}, false},
				{"non-string-authorization", map[string]any{headersKey: map[string]any{"Authorization": 42}}, false},
				{"invalid-headers", map[string]any{headersKey: "native-secret"}, false},
			}
			for _, key := range []string{"bearer_token", "env_http_headers", "auth", "oauth", "authProviderType"} {
				cases = append(cases, moveCase{key, map[string]any{key: "native-secret"}, false})
			}
			if vendor == "codex" {
				cases = append(cases, moveCase{"env-reference", map[string]any{"bearer_token_env_var": "NATIVE_TOKEN"}, true})
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					s, p, path := mcpSyncFixture(t, vendor)
					tc.fields[endpointKey] = "https://old.example/mcp"
					native := map[string]any{serversKey: map[string]any{"memory": tc.fields}}
					var old []byte
					if vendor == "codex" {
						var out bytes.Buffer
						if err := toml.NewEncoder(&out).Encode(native); err != nil {
							t.Fatal(err)
						}
						old = out.Bytes()
					} else {
						var err error
						old, err = json.Marshal(native)
						if err != nil {
							t.Fatal(err)
						}
					}
					if err := syncAtomic(path, old); err != nil {
						t.Fatal(err)
					}
					fragment := `{"name":"memory","transport":"http","url":"https://new.example/mcp","bearerToken":"` + secret + `"}`
					preview := mcpSyncPreview("move-preview", p, fragment)
					view, err := s.Handle(context.Background(), p, preview)
					if !tc.allowed {
						if err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "native-secret") {
							t.Fatal("endpoint move retained native authentication or disclosed a token")
						}
						if tc.name == "wrong-case" || tc.name == "conflicting-case" || tc.name == "invalid-headers" {
							same := strings.Replace(fragment, "https://new.example/mcp", "https://old.example/mcp", 1)
							if _, _, err := syncMergeMCP(vendor, old, []byte(same)); err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "native-secret") {
								t.Fatal("invalid native headers were accepted at the same endpoint or disclosed a token")
							}
						}
						assertSyncFile(t, path, string(old))
						return
					}
					if err != nil || view.SafeToAutoApply {
						t.Fatalf("explicit bearer replacement could not be previewed for approval: %v", err)
					}
					mustSync(t, s, p, syncApply("move-apply", "move-preview", p, preview, view.CurrentHash))
					entry := readMCPNative(t, vendor, path)[serversKey].(map[string]any)["memory"].(map[string]any)
					if entry[endpointKey] != "https://new.example/mcp" || entry[headersKey].(map[string]any)["Authorization"] != "Bearer "+secret || entry["bearer_token_env_var"] != nil {
						t.Fatal("explicit bearer replacement retained stale authentication or endpoint")
					}
				})
			}
		})
	}
}

func TestResourceSyncHTTPMCPCodexSwitchBearerAuthentication(t *testing.T) {
	for _, move := range []bool{false, true} {
		t.Run(fmt.Sprintf("move-%t", move), func(t *testing.T) {
			s, p, path := mcpSyncFixture(t, "codex")
			old := "[mcp_servers.memory]\nurl = \"https://old.example/mcp\"\nbearer_token_env_var = \"NATIVE_TOKEN\"\n"
			if err := syncAtomic(path, []byte(old)); err != nil {
				t.Fatal(err)
			}
			endpoint := "https://old.example/mcp"
			if move {
				endpoint = "https://new.example/mcp"
			}
			fragment := `{"name":"memory","transport":"http","url":"` + endpoint + `","bearerToken":"switch-secret"}`
			preview := mcpSyncPreview("to-static-preview", p, fragment)
			view := mustSync(t, s, p, preview)
			mustSync(t, s, p, syncApply("to-static-apply", "to-static-preview", p, preview, view.CurrentHash))
			entry := readMCPNative(t, "codex", path)["mcp_servers"].(map[string]any)["memory"].(map[string]any)
			if entry["bearer_token_env_var"] != nil || entry["http_headers"].(map[string]any)["Authorization"] != "Bearer switch-secret" {
				t.Fatal("switching to static bearer retained the environment reference")
			}
			if move {
				endpoint = "https://another.example/mcp"
			}
			fragment = `{"name":"memory","transport":"http","url":"` + endpoint + `","bearerTokenEnvVar":"NEW_TOKEN"}`
			preview = mcpSyncPreview("to-env-preview", p, fragment)
			view = mustSync(t, s, p, preview)
			mustSync(t, s, p, syncApply("to-env-apply", "to-env-preview", p, preview, view.CurrentHash))
			entry = readMCPNative(t, "codex", path)["mcp_servers"].(map[string]any)["memory"].(map[string]any)
			if entry["bearer_token_env_var"] != "NEW_TOKEN" || entry["http_headers"] != nil || entry["url"] != endpoint {
				t.Fatal("switching to environment bearer retained the static header or empty header map")
			}
		})
	}
}

func TestResourceSyncHTTPMCPDoesNotMoveImplicitNativeAuthentication(t *testing.T) {
	for _, tc := range []struct{ vendor, old string }{
		{"codex", "[mcp_servers.memory]\nurl = \"https://old.example/mcp\"\nbearer_token_env_var = \"NATIVE_TOKEN\"\n"},
		{"pi", `{"mcpServers":{"memory":{"url":"https://old.example/mcp","headers":{"Authorization":"Bearer ${NATIVE_TOKEN}"}}}}`},
		{"antigravity", `{"mcpServers":{"memory":{"serverUrl":"https://old.example/mcp","headers":{"Authorization":"native-placeholder"}}}}`},
	} {
		moved := []byte(`{"name":"memory","transport":"http","url":"https://new.example/mcp"}`)
		if _, _, err := syncMergeMCP(tc.vendor, []byte(tc.old), moved); err == nil {
			t.Fatalf("moved implicit native authentication to another URL for %s", tc.vendor)
		}
		same := []byte(`{"name":"memory","transport":"http","url":"https://old.example/mcp"}`)
		out, safe, err := syncMergeMCP(tc.vendor, []byte(tc.old), same)
		if err != nil || safe || (!bytes.Contains(out, []byte("NATIVE_TOKEN")) && !bytes.Contains(out, []byte("native-placeholder"))) {
			t.Fatalf("same endpoint did not preserve native authentication for %s: %v", tc.vendor, err)
		}
		if tc.vendor != "antigravity" {
			explicit := []byte(`{"name":"memory","transport":"http","url":"https://new.example/mcp","bearerTokenEnvVar":"NEW_MEMORY_TOKEN"}`)
			out, safe, err = syncMergeMCP(tc.vendor, []byte(tc.old), explicit)
			if err != nil || safe || !bytes.Contains(out, []byte("NEW_MEMORY_TOKEN")) || bytes.Contains(out, []byte("NATIVE_TOKEN")) {
				t.Fatalf("explicit replacement did not safely replace the single bearer reference for %s: %v", tc.vendor, err)
			}
		}
	}
	for _, tc := range []struct{ vendor, old string }{
		{"codex", "[mcp_servers.memory]\nurl = \"https://old.example/mcp\"\nbearer_token_env_var = \"NATIVE_TOKEN\"\n[mcp_servers.memory.http_headers]\nX-API-Key = \"native-placeholder\"\n"},
		{"codex", "[mcp_servers.memory]\nurl = \"https://old.example/mcp\"\n[mcp_servers.memory.env_http_headers]\nX-API-Key = \"NATIVE_TOKEN\"\n"},
		{"pi", `{"mcpServers":{"memory":{"url":"https://old.example/mcp","headers":{"Authorization":"Bearer ${NATIVE_TOKEN}","X-API-Key":"native-placeholder"}}}}`},
		{"pi", `{"mcpServers":{"memory":{"url":"https://old.example/mcp","oauth":{"clientId":"native-placeholder"}}}}`},
	} {
		explicit := []byte(`{"name":"memory","transport":"http","url":"https://new.example/mcp","bearerTokenEnvVar":"NEW_MEMORY_TOKEN"}`)
		if _, _, err := syncMergeMCP(tc.vendor, []byte(tc.old), explicit); err == nil {
			t.Fatalf("an explicit bearer reference moved extra native authentication for %s", tc.vendor)
		}
	}
}

func TestResourceSyncHTTPMCPRuntimeKeepsOnlyTypedMetadata(t *testing.T) {
	r, roots, p := runtimeSyncFixture(t)
	const content = `{"name":"runtime-memory","transport":"http","url":"https://runtime-marker.example/mcp","bearerToken":"runtime-secret-never-disclose"}`
	preview := mcpSyncPreview("runtime-mcp-preview", p, content)
	view := executeRuntimeSync(t, r, preview)
	if !view.SafeToAutoApply || view.PathLabel != "$CODEX_HOME/config.toml" {
		t.Fatal("runtime omitted the typed MCP preview or automatic safety")
	}
	apply := syncApply("runtime-mcp-apply", "runtime-mcp-preview", p, preview, view.CurrentHash)
	assertSyncTestTarget(t, r.resourceSync, p, apply)
	result := executeRuntimeSync(t, r, apply)
	if result.AppliedHash != view.ResultHash {
		t.Fatal("runtime MCP apply did not use the exact preview result")
	}
	if _, err := os.Stat(filepath.Join(roots.Codex, "config.toml")); err != nil {
		t.Fatal(err)
	}
	r.store.mu.Lock()
	state, err := json.Marshal(r.store.data)
	r.store.mu.Unlock()
	if err != nil || bytes.Contains(state, []byte("runtime-marker.example")) || bytes.Contains(state, []byte("runtime-secret-never-disclose")) {
		t.Fatal("runtime persisted the MCP resource instead of bounded metadata")
	}
}

func TestResourceSyncHTTPMCPMissingEndpointCannotBindNativeAuthentication(t *testing.T) {
	for _, tc := range []struct{ vendor, old string }{
		{"codex", "[mcp_servers.memory]\nbearer_token_env_var = \"NATIVE_TOKEN\"\n"},
		{"pi", `{"mcpServers":{"memory":{"headers":{"Authorization":"Bearer ${NATIVE_TOKEN}"}}}}`},
		{"antigravity", `{"mcpServers":{"memory":{"headers":{"Authorization":"native-placeholder"}}}}`},
		{"pi", `{"mcpServers":{"memory":{"oauth":{"clientId":"native-placeholder"}}}}`},
	} {
		t.Run(tc.vendor, func(t *testing.T) {
			s, p, path := mcpSyncFixture(t, tc.vendor)
			if err := syncAtomic(path, []byte(tc.old)); err != nil {
				t.Fatal(err)
			}
			preview := mcpSyncPreview("missing-endpoint", p, `{"name":"memory","transport":"http","url":"https://new.example/mcp"}`)
			if _, err := s.Handle(context.Background(), p, preview); err == nil {
				t.Fatal("an unknown old destination implicitly bound native authentication to the new URL")
			}
			assertSyncFile(t, path, tc.old)
		})
	}
	for _, tc := range []struct{ vendor, old string }{
		{"codex", "[mcp_servers.memory]\nbearer_token_env_var = \"NATIVE_TOKEN\"\n"},
		{"pi", `{"mcpServers":{"memory":{"headers":{"Authorization":"Bearer ${NATIVE_TOKEN}"}}}}`},
	} {
		explicit := []byte(`{"name":"memory","transport":"http","url":"https://new.example/mcp","bearerTokenEnvVar":"NEW_MEMORY_TOKEN"}`)
		out, safe, err := syncMergeMCP(tc.vendor, []byte(tc.old), explicit)
		if err != nil || safe || !bytes.Contains(out, []byte("NEW_MEMORY_TOKEN")) || bytes.Contains(out, []byte("NATIVE_TOKEN")) {
			t.Fatalf("explicitly replacing the sole bearer reference failed for %s: %v", tc.vendor, err)
		}
	}
	placeholder := []byte(`{"mcpServers":{"memory":{"enabled":false}}}`)
	fragment := []byte(`{"name":"memory","transport":"http","url":"https://new.example/mcp"}`)
	if out, safe, err := syncMergeMCP("pi", placeholder, fragment); err != nil || safe || !bytes.Contains(out, []byte(`"enabled": false`)) {
		t.Fatalf("an inert native placeholder could not be merged without automatic approval: %v", err)
	}
}

func TestResourceSyncHTTPMCPRejectsConflictingNativeState(t *testing.T) {
	fragment := []byte(`{"name":"shared-memory","transport":"http","url":"https://example/mcp","bearerTokenEnvVar":"AIB_MEMORY_MCP_TOKEN"}`)
	for _, tc := range []struct{ vendor, old string }{
		{"codex", "[mcp_servers.shared-memory]\ncommand = \"native-command\"\n"},
		{"pi", `{"mcpServers":{"shared-memory":{"command":"native-command"}}}`},
		{"pi", `{"mcpServers":{"shared_memory":{"url":"https://native.example/mcp"}}}`},
		{"pi", `{"mcpServers":{"shared-memory":{"url":"https://native.example/mcp","headers":{"authorization":"private"}}}}`},
		{"pi", `{"mcpServers":[]}`},
		{"pi", `{"mcpServers":{"shared-memory":null}}`},
		{"pi", `{"mcpServers":{},"mcpServers":{}}`},
		{"pi", `{"mcpServers":{}} {}`},
		{"pi", `[]`},
	} {
		if _, _, err := syncMergeMCP(tc.vendor, []byte(tc.old), fragment); err == nil {
			t.Fatalf("conflicting native state accepted: %s %s", tc.vendor, tc.old)
		}
	}
}

func TestResourceSyncHTTPMCPConcurrentChangeRequiresNewPreview(t *testing.T) {
	s, p, path := mcpSyncFixture(t, "pi")
	preview := mcpSyncPreview("cas-preview", p, `{"name":"memory","transport":"http","url":"https://example/mcp"}`)
	view := mustSync(t, s, p, preview)
	if !view.SafeToAutoApply || view.CurrentHash != "absent" {
		t.Fatal("absent MCP file was not safe")
	}
	const external = `{"mcpServers":{"user-change":{"url":"https://native.example/mcp"}}}`
	if err := syncAtomic(path, []byte(external)); err != nil {
		t.Fatal(err)
	}
	apply := syncApply("cas-apply", "cas-preview", p, preview, view.CurrentHash)
	assertSyncTestTarget(t, s, p, apply)
	if _, err := s.Handle(context.Background(), p, apply); err == nil {
		t.Fatal("concurrent native change was overwritten")
	}
	assertSyncFile(t, path, external)
}

func TestResourceSyncSkillAutoSafetyAndAdvertisedTargetBoundary(t *testing.T) {
	s, roots, p := syncFixture(t)
	content := "---\nname: review-code\ndescription: Review code\n---\nDo the review.\n"
	preview := syncPreview("skill-auto-preview", p, content)
	preview["targetId"], preview["resourceKind"], preview["filename"] = "codex-user-skills", "skill", "SKILL.md"
	view := mustSync(t, s, p, preview)
	if !view.SafeToAutoApply {
		t.Fatal("absent skill was not safe")
	}
	mustSync(t, s, p, syncApply("skill-auto-apply", "skill-auto-preview", p, preview, view.CurrentHash))
	preview["operationId"] = "skill-auto-same"
	if !mustSync(t, s, p, preview).SafeToAutoApply {
		t.Fatal("identical skill was not safe")
	}
	path := filepath.Join(roots.Home, ".agents", "skills", "review-code", "SKILL.md")
	if err := syncAtomic(path, []byte(content+"Native changes.\n")); err != nil {
		t.Fatal(err)
	}
	preview["operationId"] = "skill-auto-conflict"
	if mustSync(t, s, p, preview).SafeToAutoApply {
		t.Fatal("changed native skill allowed a first automatic overwrite")
	}
	preview["targetId"], preview["operationId"] = "codex-user-unadvertised", "unadvertised"
	if _, err := s.Handle(context.Background(), p, preview); err == nil {
		t.Fatal("unadvertised resource target was accepted")
	}
}
