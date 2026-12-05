package platform

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func startupPeer(t *testing.T, mode string) HarnessConfig {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return HarnessConfig{ID: "antigravity", Name: "Explicit public startup peer", Protocol: "acp", Command: executable, Args: []string{"-test.run=^TestHarnessStartupPeer$", "--", mode}}
}

func TestHarnessStartupPeer(t *testing.T) {
	mode := os.Args[len(os.Args)-1]
	if mode != "startup-peer-slow" && mode != "startup-peer-catalog" {
		return
	}
	marker, err := os.OpenFile(".startup-peer-launched", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		os.Exit(2)
	}
	_, _ = marker.WriteString("1")
	_ = marker.Close()
	encoder := json.NewEncoder(os.Stdout)
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		var request map[string]any
		if json.Unmarshal(scanner.Bytes(), &request) != nil {
			os.Exit(3)
		}
		var result map[string]any
		switch stringValue(request, "method") {
		case "initialize":
			if mode == "startup-peer-slow" {
				time.Sleep(1250 * time.Millisecond)
			}
			result = map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"loadSession": true, "sessionCapabilities": map[string]any{"list": map[string]any{}}}}
		case "session/new":
			result = map[string]any{"sessionId": "startup-native", "configOptions": []any{map[string]any{"id": "model", "category": "model", "type": "select", "currentValue": "peer-small", "options": []any{map[string]any{"name": "Small", "value": "peer-small"}}}}, "availableCommands": []any{map[string]any{"name": "review", "description": "Explicit test command"}}}
		case "session/list":
			result = map[string]any{"sessions": []any{}}
		default:
			os.Exit(4)
		}
		_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": result})
	}
	os.Exit(0)
}

func TestHarnessStartupBudgetsAreBoundedAndNotNativeIdentity(t *testing.T) {
	profile := HarnessConfig{ID: "peer", Name: "Peer", Protocol: "acp", Command: "not-launched", Args: []string{}}
	originalHash := profileFingerprint(profile)
	legacyHash := sha256.Sum256([]byte(`{"id":"peer","name":"Peer","protocol":"acp","command":"not-launched","args":[]}`))
	if originalHash != hex.EncodeToString(legacyHash[:]) {
		t.Fatal("startup configuration changed the persisted pre-field native fingerprint")
	}
	for _, seconds := range []int{0, 1, 120, 180} {
		profile.StartupTimeoutSeconds = seconds
		duration, err := profile.startupTimeout()
		expected := time.Duration(seconds) * time.Second
		if seconds == 0 {
			expected = 30 * time.Second
		}
		if err != nil || duration != expected || profileFingerprint(profile) != originalHash {
			t.Fatalf("startup budget altered identity or duration: %d %v %v", seconds, duration, err)
		}
	}
	profile.Command = "different-native-command"
	if profileFingerprint(profile) == originalHash {
		t.Fatal("executable change did not invalidate native identity")
	}
	for _, seconds := range []int{-1, 181} {
		profile.StartupTimeoutSeconds = seconds
		cfg := Config{ControllerURL: "https://controller.test", Name: "Node", Roots: []string{t.TempDir()}, Capacity: 1, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "startupTimeoutSeconds") {
			t.Fatalf("invalid startup budget accepted: %d %v", seconds, err)
		}
	}
	for _, preset := range Presets() {
		duration, err := preset.startupTimeout()
		expected := 30 * time.Second
		if preset.ID == "pi" {
			expected = 120 * time.Second
		}
		if err != nil || duration != expected {
			t.Fatalf("unintended preset budget: %s %v %v", preset.ID, duration, err)
		}
	}
}

func TestACPSlowStartupUsesOnlyItsConfiguredBudgetAndHonorsCaller(t *testing.T) {
	for _, test := range []struct {
		name     string
		seconds  int
		caller   time.Duration
		succeeds bool
	}{{"bounded-failure", 1, 0, false}, {"explicit-slow-startup", 4, 0, true}, {"caller-cancellation", 4, 100 * time.Millisecond, false}} {
		t.Run(test.name, func(t *testing.T) {
			profile := startupPeer(t, "startup-peer-slow")
			profile.StartupTimeoutSeconds = test.seconds
			adapter, _ := NewACP(profile, t.TempDir(), newNativeSink().emit)
			defer adapter.Close()
			ctx := context.Background()
			var cancel context.CancelFunc
			if test.caller > 0 {
				ctx, cancel = context.WithTimeout(ctx, test.caller)
				defer cancel()
			}
			started := time.Now()
			_, _, err := adapter.Open(ctx, "")
			if test.succeeds {
				if err != nil || time.Since(started) < 1250*time.Millisecond {
					t.Fatalf("slow public startup was not observed: %v", err)
				}
			} else if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("startup deadline lost: %v", err)
			}
		})
	}
}

func TestAntigravityDiscoveryUsesStandardInstallAndPreservesOverride(t *testing.T) {
	home := t.TempDir()
	local := t.TempDir()
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", home)
		t.Setenv("LOCALAPPDATA", local)
	} else {
		t.Setenv("HOME", home)
	}
	t.Setenv("PATH", "")
	bin := filepath.Join(home, ".local", "bin")
	name := "agy"
	if runtime.GOOS == "windows" {
		bin = filepath.Join(local, "agy", "bin")
		name += ".exe"
	}
	if err := os.MkdirAll(bin, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, name), []byte("installation discovery must not execute this fixture"), 0700); err != nil {
		t.Fatal(err)
	}
	cfg := Config{ControllerURL: "https://controller.test", Name: "Node", Roots: []string{home}, Capacity: 1}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	var profile HarnessConfig
	for _, candidate := range cfg.Harnesses {
		if candidate.ID == "antigravity" {
			profile = candidate
		}
	}
	if profile.Protocol != "acp" || profile.Command != "agy" || !reflect.DeepEqual(profile.Args, []string{"acp"}) {
		t.Fatalf("independent AGY preset missing: %+v", profile)
	}
	found := discoverProfiles([]HarnessConfig{profile}, true)
	if len(found) != 1 || !found[0].Available || !strings.Contains(found[0].Reason, "unverified") {
		t.Fatalf("AGY installation discovery: %+v", found)
	}
	profile.Command = "owner-command"
	profile.Args = []string{"acp", "owner-option"}
	profile.StartupTimeoutSeconds = 5
	merged := mergeHarnessProfiles([]HarnessConfig{profile}, true)
	if !reflect.DeepEqual(merged[0], profile) {
		t.Fatal("discovery rewrote the owner AGY override")
	}
}

func TestACPCatalogAvoidsColdStartAndUsesActiveNativeMetadata(t *testing.T) {
	cwd := t.TempDir()
	profile := startupPeer(t, "startup-peer-catalog")
	r, err := NewRuntime(Config{ControllerURL: "https://controller.test", Name: "Node", Roots: []string{cwd}, Capacity: 1, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	r.ctx = context.Background()
	defer func() { r.shutdown(); _ = r.store.Close() }()
	if err = r.store.Enroll("machine", "token"); err != nil {
		t.Fatal(err)
	}
	request := Command{Payload: map[string]any{"harnessId": profile.ID, "cwd": cwd, "kind": "catalog"}}
	before, err := r.inspection(request)
	if err != nil || before.Capabilities != (InspectionCapabilities{}) || len(before.Warnings) == 0 {
		t.Fatalf("unnegotiated catalog invented native capabilities: %+v %v", before, err)
	}
	marker := filepath.Join(cwd, ".startup-peer-launched")
	if _, err = os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("composer catalog launched a native process")
	}
	if err = r.open(Command{SessionID: "agy-session", Payload: map[string]any{"harnessId": profile.ID, "cwd": cwd}}); err != nil {
		t.Fatal(err)
	}
	after, err := r.inspection(request)
	if err != nil || len(after.Models) != 1 || len(after.Tokens) != 1 || !after.Capabilities.NativeSessions {
		t.Fatalf("active ACP metadata unavailable: %+v %v", after, err)
	}
	launched, _ := os.ReadFile(marker)
	if string(launched) != "1" {
		t.Fatal("active catalog launched another native process")
	}
	request.Payload["kind"] = "native_sessions"
	page, err := r.inspection(request)
	if err != nil || !page.Capabilities.NativeSessions {
		t.Fatalf("explicit listing did not negotiate native capabilities: %+v %v", page, err)
	}
	launched, _ = os.ReadFile(marker)
	if string(launched) != "11" {
		t.Fatal("explicit native inspection did not use a real public-protocol peer")
	}
}
