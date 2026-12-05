package platform

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func accountProfile(t *testing.T, protocol string) HarnessConfig {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return HarnessConfig{ID: "account-fixture", Protocol: protocol, Command: executable, Args: []string{"-test.run=^TestNativeAccountPeer$", "--", "native-account-peer"}}
}

func TestNativeAccountPeer(t *testing.T) {
	if os.Args[len(os.Args)-1] != "native-account-peer" {
		return
	}
	cwd, _ := os.Getwd()
	_ = os.WriteFile(filepath.Join(cwd, "account-started"), []byte("synthetic"), 0600)
	raw, _ := os.ReadFile(filepath.Join(cwd, "account-fixture.json"))
	fixture := map[string]any{}
	if json.Unmarshal(raw, &fixture) != nil {
		os.Exit(80)
	}
	send := func(value any) { _ = json.NewEncoder(os.Stdout).Encode(value) }
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		request := map[string]any{}
		if json.Unmarshal(scanner.Bytes(), &request) != nil {
			os.Exit(81)
		}
		file, err := os.OpenFile(filepath.Join(cwd, "account-rpc.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			os.Exit(82)
		}
		_ = json.NewEncoder(file).Encode(request)
		_ = file.Close()
		method := stringValue(request, "method")
		if method == "initialized" {
			continue
		}
		key := ""
		switch method {
		case "initialize":
			key = "initialize"
		case "account/read":
			params := objectValue(request, "params")
			if len(params) != 1 || params["refreshToken"] != false {
				os.Exit(83)
			}
			key = "account"
		case "account/rateLimits/read":
			key = "quotas"
		default:
			// No login, thread, generation, filesystem or private credential API is a fixture capability.
			os.Exit(84)
		}
		if failure, ok := fixture[key+"Error"]; ok {
			send(map[string]any{"id": request["id"], "error": failure})
		} else {
			value := fixture[key]
			if value == nil {
				value = map[string]any{}
			}
			send(map[string]any{"id": request["id"], "result": value})
		}
	}
	os.Exit(0)
}

func accountFixture(t *testing.T, fixture map[string]any) string {
	t.Helper()
	cwd := t.TempDir()
	raw, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(cwd, "account-fixture.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	return cwd
}

func accountCalls(t *testing.T, cwd string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(cwd, "account-rpc.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	methods := []string{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var request map[string]any
		if json.Unmarshal([]byte(line), &request) != nil {
			t.Fatal("invalid fixture request log")
		}
		methods = append(methods, stringValue(request, "method"))
	}
	return methods
}

func quotaWindow(used float64) map[string]any {
	return map[string]any{"usedPercent": used, "windowDurationMins": float64(300), "resetsAt": float64(1700000000)}
}

func chatGPTAccount() map[string]any {
	return map[string]any{"account": map[string]any{"type": "chatgpt", "email": "owner@example.test", "planType": "plus", "accessToken": "fixture-secret-must-not-leak"}, "requiresOpenaiAuth": true}
}

func TestNativeAccountPublicInspection(t *testing.T) {
	privateError := map[string]any{"code": -32000, "message": "fixture-secret-must-not-leak"}
	multi := map[string]any{"rateLimitsByLimitId": map[string]any{"codex": map[string]any{"primary": quotaWindow(25.5), "secondary": quotaWindow(50), "limitName": "Codex"}, "other": map[string]any{"primary": quotaWindow(0)}}, "rateLimits": map[string]any{"primary": quotaWindow(99)}}
	for _, test := range []struct {
		name, status, quotaStatus string
		fixture                   map[string]any
		quotaCount                int
		wantWarning, unsupported  bool
		wantRates                 bool
	}{
		{"chatgpt-multi", "authenticated", "available", map[string]any{"account": chatGPTAccount(), "quotas": multi}, 3, false, false, true},
		{"signed-out", "signed_out", "not_applicable", map[string]any{"account": map[string]any{"account": nil, "requiresOpenaiAuth": true}}, 0, false, false, false},
		{"not-required", "not_required", "not_applicable", map[string]any{"account": map[string]any{"account": nil, "requiresOpenaiAuth": false}}, 0, false, false, false},
		{"api-key", "authenticated", "not_applicable", map[string]any{"account": map[string]any{"account": map[string]any{"type": "apiKey", "email": "ignored@example.test", "planType": "ignored", "apiKey": "fixture-secret-must-not-leak"}, "requiresOpenaiAuth": true}}, 0, false, false, false},
		{"unsupported", "", "", map[string]any{"accountError": map[string]any{"code": -32601, "message": "fixture-secret-must-not-leak"}}, 0, true, true, false},
		{"identity-failed", "unavailable", "unavailable", map[string]any{"accountError": privateError}, 0, true, false, false},
		{"initialization-failed", "unavailable", "unavailable", map[string]any{"initializeError": privateError}, 0, true, false, false},
		{"invalid-identity", "unavailable", "unavailable", map[string]any{"account": map[string]any{"account": map[string]any{"type": "chatgpt", "email": "Owner <owner@example.test>"}, "requiresOpenaiAuth": true}}, 0, true, false, false},
		{"quota-failed-keeps-identity", "authenticated", "unavailable", map[string]any{"account": chatGPTAccount(), "quotasError": privateError}, 0, true, false, true},
		{"quota-unsupported-keeps-identity", "authenticated", "unavailable", map[string]any{"account": chatGPTAccount(), "quotasError": map[string]any{"code": -32601, "message": "fixture-secret-must-not-leak"}}, 0, true, false, true},
		{"quota-empty-is-not-zero", "authenticated", "unavailable", map[string]any{"account": chatGPTAccount(), "quotas": map[string]any{"rateLimitsByLimitId": map[string]any{}}}, 0, true, false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cwd := accountFixture(t, test.fixture)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			result, err := inspectNative(ctx, accountProfile(t, "codex-app-server"), cwd, InspectionRequest{Kind: "account"})
			if err != nil || result.Kind != "account" || result.Capabilities.Account == test.unsupported || (len(result.Warnings) > 0) != test.wantWarning {
				t.Fatalf("unexpected account result: %#v %v", result, err)
			}
			if test.unsupported {
				if result.Account != nil {
					t.Fatal("unsupported account lookup invented identity")
				}
			} else {
				a := result.Account
				if a == nil || a.Status != test.status || a.QuotaStatus != test.quotaStatus || a.Quotas == nil || len(a.Quotas) != test.quotaCount {
					t.Fatalf("incorrect identity or quota status: %#v", a)
				}
				if _, err := time.Parse(time.RFC3339Nano, a.CheckedAt); err != nil || !strings.HasSuffix(a.CheckedAt, "Z") {
					t.Fatal("account timestamp is not UTC RFC3339")
				}
				if test.wantRates && (a.Email != "owner@example.test" || a.Plan != "plus") {
					t.Fatal("quota failure erased verified identity")
				}
				if !test.wantRates && (a.Email != "" || a.Plan != "") {
					t.Fatal("non-ChatGPT identity advertised a subscription")
				}
			}
			if len(result.Models)+len(result.Tokens)+len(result.NativeSessions)+len(result.ConfigOptions) != 0 || result.Catalog != nil || result.NativeSession != nil || result.NextCursor != "" {
				t.Fatal("account lookup included unrelated resources")
			}
			raw, _ := json.Marshal(result)
			if strings.Contains(string(raw), "fixture-secret") || strings.Contains(string(raw), "accessToken") || strings.Contains(string(raw), "apiKey\":") {
				t.Fatal("raw native credentials or errors crossed the inspection boundary")
			}
			methods := accountCalls(t, cwd)
			rates := 0
			for _, method := range methods {
				if method == "account/rateLimits/read" {
					rates++
				}
				if method != "initialize" && method != "initialized" && method != "account/read" && method != "account/rateLimits/read" {
					t.Fatalf("unexpected public method %q", method)
				}
			}
			if (rates == 1) != test.wantRates || rates > 1 {
				t.Fatalf("quota lookup ran for the wrong auth mode: %v", methods)
			}
		})
	}
}

func TestNativeAccountUnsupportedProtocolsNeverStart(t *testing.T) {
	for _, protocol := range []string{"acp", "pi-rpc", "unknown"} {
		t.Run(protocol, func(t *testing.T) {
			cwd := t.TempDir()
			result, err := inspectNative(context.Background(), accountProfile(t, protocol), cwd, InspectionRequest{Kind: "account"})
			if err != nil || result.Capabilities.Account || result.Account != nil || len(result.Warnings) == 0 {
				t.Fatalf("unsupported account result was not explicit: %#v %v", result, err)
			}
			if _, err := os.Stat(filepath.Join(cwd, "account-started")); !os.IsNotExist(err) {
				t.Fatal("unsupported account inspection started a Harness")
			}
		})
	}
}

func TestNativeAccountRequestBoundary(t *testing.T) {
	base := map[string]any{"harnessId": "codex", "cwd": t.TempDir(), "kind": "account"}
	request, err := decodeInspection(base)
	if err != nil || request.Limit != 0 {
		t.Fatalf("account acquired pagination defaults: %#v %v", request, err)
	}
	for _, field := range []string{"limit", "cursor", "nativeSessionId", "projectId", "scopeCwd", "modelId", "forceRefresh", "accessToken"} {
		for _, value := range []any{nil, "", false, 0} {
			payload := map[string]any{}
			for key, value := range base {
				payload[key] = value
			}
			payload[field] = value
			if _, err := decodeInspection(payload); err == nil {
				t.Fatalf("account accepted forbidden field %q with value %#v", field, value)
			}
		}
	}
}

func TestCodexPublicQuotaValidation(t *testing.T) {
	valid := func() map[string]any { return map[string]any{"rateLimits": map[string]any{"primary": quotaWindow(0)}} }
	quotas, err := codexPublicQuotas(valid())
	if err != nil || len(quotas) != 1 || quotas[0].ID != "codex:primary" || quotas[0].UsedPercent != 0 || quotas[0].ResetsAt != "2023-11-14T22:13:20Z" {
		t.Fatalf("legacy quota or UTC reset was changed: %#v %v", quotas, err)
	}
	for _, test := range []struct {
		field string
		value any
	}{
		{"usedPercent", nil}, {"usedPercent", "0"}, {"usedPercent", -1.0}, {"usedPercent", 101.0}, {"usedPercent", math.NaN()}, {"usedPercent", math.Inf(1)},
		{"windowDurationMins", nil}, {"windowDurationMins", 0.0}, {"windowDurationMins", 1.5}, {"windowDurationMins", 525601.0}, {"windowDurationMins", math.Inf(1)},
		{"resetsAt", nil}, {"resetsAt", "1700000000"}, {"resetsAt", 1.5}, {"resetsAt", 253402300800.0}, {"resetsAt", math.NaN()},
	} {
		response := valid()
		window := objectValue(objectValue(response, "rateLimits"), "primary")
		window[test.field] = test.value
		if result, err := codexPublicQuotas(response); err == nil || len(result) != 0 {
			t.Fatalf("invalid %s=%v was clamped or treated as zero: %#v %v", test.field, test.value, result, err)
		}
		delete(window, test.field)
		if _, err := codexPublicQuotas(response); err == nil {
			t.Fatalf("missing %s was treated as zero", test.field)
		}
	}
	for _, multi := range []any{nil, []any{}, "invalid"} {
		response := valid()
		response["rateLimitsByLimitId"] = multi
		if _, err := codexPublicQuotas(response); err == nil {
			t.Fatal("malformed multi-bucket data silently fell back to legacy")
		}
	}
	response := valid()
	response["rateLimitsByLimitId"] = map[string]any{}
	if result, err := codexPublicQuotas(response); err != nil || len(result) != 0 {
		t.Fatal("empty multi-bucket data silently fell back to legacy")
	}
	buckets := map[string]any{}
	for i := 0; i < 16; i++ {
		buckets[fmt.Sprintf("bucket-%02d", i)] = map[string]any{"primary": quotaWindow(10), "secondary": quotaWindow(20)}
	}
	response = map[string]any{"rateLimitsByLimitId": buckets}
	if result, err := codexPublicQuotas(response); err != nil || len(result) != 32 || result[0].ID != "bucket-00:primary" || result[31].ID != "bucket-15:secondary" {
		t.Fatalf("valid bounded windows were lost: %d %v", len(result), err)
	}
	buckets["too-many"] = map[string]any{"primary": quotaWindow(0)}
	if result, err := codexPublicQuotas(response); err == nil || len(result) != 0 {
		t.Fatal("oversized quota set returned a partial result")
	}
	for _, bucket := range []any{nil, []any{}, map[string]any{"primary": []any{}}, map[string]any{"limitName": "invalid\nlabel", "primary": quotaWindow(0)}} {
		if _, err := codexPublicQuotas(map[string]any{"rateLimitsByLimitId": map[string]any{"codex": bucket}}); err == nil {
			t.Fatal("malformed bucket was accepted")
		}
	}
	for _, name := range []string{"", "\t", strings.Repeat("x", 247)} {
		if _, err := codexPublicQuotas(map[string]any{"rateLimitsByLimitId": map[string]any{name: map[string]any{"primary": quotaWindow(0)}}}); err == nil {
			t.Fatal("invalid bucket identity was accepted")
		}
	}
}

func TestCodexPublicAccountValidation(t *testing.T) {
	for _, response := range []map[string]any{
		{},
		{"account": nil},
		{"account": nil, "requiresOpenaiAuth": nil},
		{"account": []any{}, "requiresOpenaiAuth": true},
		{"account": map[string]any{"type": "unknown"}, "requiresOpenaiAuth": false},
		{"account": map[string]any{"type": "chatgpt", "email": 123}, "requiresOpenaiAuth": true},
		{"account": map[string]any{"type": "chatgpt", "email": "Owner <owner@example.test>"}, "requiresOpenaiAuth": true},
		{"account": map[string]any{"type": "chatgpt", "email": "invalid\n@example.test"}, "requiresOpenaiAuth": true},
		{"account": map[string]any{"type": "chatgpt", "planType": []any{}}, "requiresOpenaiAuth": true},
		{"account": map[string]any{"type": "chatgpt", "planType": strings.Repeat("x", 129)}, "requiresOpenaiAuth": true},
	} {
		if identity, _, err := codexPublicAccount(response); err == nil || identity != nil {
			t.Fatal("malformed public identity was presented as authenticated")
		}
	}
	identity, chatGPT, err := codexPublicAccount(map[string]any{"account": map[string]any{"type": "chatgpt", "email": nil, "planType": nil}, "requiresOpenaiAuth": true})
	if err != nil || !chatGPT || identity.Status != "authenticated" || identity.Email != "" || identity.Plan != "" {
		t.Fatal("nullable public labels invented an identity field or hid an authenticated account")
	}
}

func TestNativeAccountUnsupportedResultPersistsWithoutCatalogCache(t *testing.T) {
	cwd, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStore(statePath, "https://controller.example.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err = store.Enroll("machine-fixture", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	profile := accountProfile(t, "acp")
	runtime := &Runtime{ctx: context.Background(), store: store, cfg: Config{Roots: []string{cwd}, Harnesses: []HarnessConfig{profile}}}
	command := Command{ID: "account-command", MachineID: "machine-fixture", Type: "inspect", Payload: map[string]any{"harnessId": profile.ID, "cwd": cwd, "kind": "account"}}
	if _, err = store.Begin(command, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	result, err := runtime.inspection(command)
	if err != nil || result.Capabilities.Account || len(result.Warnings) == 0 || len(runtime.catalogs) != 0 {
		t.Fatalf("unsupported account was cached or lost its warning: %#v %v", result, err)
	}
	if err = store.Complete(command, map[string]any{"ok": true, "data": result}); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(statePath, "https://controller.example.test")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	record := reopened.data.Commands[command.ID]
	if !record.Complete || record.Result["ok"] != true || len(reopened.data.Outbox) != 1 {
		t.Fatal("unsupported account result was not durably completed")
	}
	data := objectValue(record.Result, "data")
	if data["kind"] != "account" || objectValue(data, "capabilities")["account"] == true || !reflect.DeepEqual(data["warnings"], []any{result.Warnings[0]}) {
		t.Fatalf("unsupported result changed during persistence: %#v", data)
	}
}

// Opt-in export lets a separate Controller test consume actual bounded Node
// results and durable ACK bytes without adding a cross-repository dependency.
func TestNativeAccountExportContractResults(t *testing.T) {
	directory := os.Getenv("AI_BUILDER_ACCOUNT_CONTRACT_EXPORT")
	if directory == "" {
		t.Skip("contract export was not requested")
	}
	if !filepath.IsAbs(directory) {
		t.Fatal("contract export requires an explicit absolute artifact directory")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := map[string]any{"producer": "Node inspectNative + boundedInspection + Store.Complete", "realProviderUsed": false, "cases": []any{}}
	for _, name := range []string{"ready", "partial", "unsupported"} {
		fixture := map[string]any{"account": chatGPTAccount(), "quotas": map[string]any{"rateLimitsByLimitId": map[string]any{"codex": map[string]any{"primary": quotaWindow(25)}}}}
		protocol := "codex-app-server"
		if name == "partial" {
			fixture["quotasError"] = map[string]any{"code": -32000, "message": "fixture-private-error"}
		} else if name == "unsupported" {
			protocol = "acp"
		}
		cwd := accountFixture(t, fixture)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		result, err := inspectNative(ctx, accountProfile(t, protocol), cwd, InspectionRequest{Kind: "account"})
		cancel()
		result, err = boundedInspection(result, err)
		if err != nil {
			t.Fatal(err)
		}
		store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), "https://controller.example.test")
		if err != nil {
			t.Fatal(err)
		}
		command := Command{ID: "account-contract-" + name, MachineID: "machine-fixture", Type: "inspect", Payload: map[string]any{"harnessId": "account-fixture", "cwd": cwd, "kind": "account"}}
		err = store.Enroll("machine-fixture", "fixture-token")
		if err == nil {
			_, err = store.Begin(command, strings.Repeat("a", 64))
		}
		if err == nil {
			err = store.Complete(command, map[string]any{"ok": true, "data": result})
		}
		if err != nil {
			_ = store.Close()
			t.Fatal(err)
		}
		raw := append([]byte(nil), store.data.Outbox[0].Body...)
		if err = store.Close(); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(directory, name+"-ack.json")
		stream, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		_, err = stream.Write(raw)
		closeErr := stream.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("contract export failed: %v %v", err, closeErr)
		}
		hash := sha256.Sum256(raw)
		manifest["cases"] = append(manifest["cases"].([]any), map[string]any{"name": name, "ack": file, "sha256": hex.EncodeToString(hash[:]), "bounded": true, "durablyCompleted": true})
	}
	raw, _ := json.MarshalIndent(manifest, "", "  ")
	file := filepath.Join(directory, "manifest.json")
	stream, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Write(raw)
	closeErr := stream.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("contract manifest export failed: %v %v", err, closeErr)
	}
}
