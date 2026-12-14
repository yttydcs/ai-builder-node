package platform

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestNodeBuildReport(t *testing.T) {
	version, channel, commit, built, pubKey := BuildVersion, BuildChannel, BuildCommit, BuildTime, ReleasePublicKeyHex
	t.Cleanup(func() {
		BuildVersion, BuildChannel, BuildCommit, BuildTime, ReleasePublicKeyHex = version, channel, commit, built, pubKey
	})
	BuildVersion, BuildChannel, BuildCommit, BuildTime, ReleasePublicKeyHex = "dev-21-2b4851b", "dev", "2b4851b", "2026-12-08T14:00:00Z", ""
	t.Setenv("AI_BUILDER_OTA_PUBLIC_KEY", "")
	t.Setenv("AI_BUILDER_REQUIRE_SIGNED_OTA", "")
	r := &Runtime{store: &Store{}, cfg: Config{Name: "node", Capacity: 1}, updateMode: "binary"}
	for _, payload := range []map[string]any{r.machinePayload(), r.heartbeatPayload()} {
		if payload["version"] != BuildVersion || payload["nodeChannel"] != BuildChannel || payload["nodeCommit"] != BuildCommit ||
			payload["buildTime"] != BuildTime || payload["selfUpdateMode"] != "binary" || payload["selfUpdate"] != true ||
			payload["signedSelfUpdate"] != false {
			t.Fatal(payload)
		}
	}
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AI_BUILDER_OTA_PUBLIC_KEY", hex.EncodeToString(pub))
	for _, payload := range []map[string]any{r.machinePayload(), r.heartbeatPayload()} {
		if payload["signedSelfUpdate"] != true {
			t.Fatalf("expected signedSelfUpdate=true when valid OTA public key is configured: %+v", payload)
		}
	}
	t.Setenv("AI_BUILDER_OTA_PUBLIC_KEY", "not-a-valid-key")
	if r.heartbeatPayload()["signedSelfUpdate"] != false {
		t.Fatal("expected signedSelfUpdate=false when configured OTA public key is invalid")
	}
	for _, tc := range []struct {
		override  string
		container bool
		want      string
	}{
		{"", false, "binary"}, {"", true, "container"}, {"container", false, "container"}, {"disabled", true, "disabled"},
	} {
		if mode := detectSelfUpdateMode(tc.override, tc.container); mode != tc.want {
			t.Fatalf("mode = %q, want %q", mode, tc.want)
		}
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "kubernetes.example.test")
	t.Setenv("AI_BUILDER_SELF_UPDATE", "")
	if mode := localSelfUpdateMode(); mode != "container" {
		t.Fatalf("Kubernetes mode = %q", mode)
	}
}

func testNodeUpdateBinary(t *testing.T) []byte {
	t.Helper()
	dir := t.TempDir()
	source := filepath.Join(dir, "main.go")
	body := `package main
import ("fmt"; "io"; "os")
func main() {
	if len(os.Args) > 1 && os.Args[1] == "--version" {
		if os.Getenv("AIB_TEST_FAIL_VERSION") != "" { os.Exit(3) }
		fmt.Println("dev-2")
		return
	}
	fmt.Println("ready")
	_, _ = io.Copy(io.Discard, os.Stdin)
}`
	if err := os.WriteFile(source, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "fixture.exe")
	cmd := exec.Command("go", "build", "-o", path, source)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build update fixture: %v: %s", err, output)
	}
	binary, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return binary
}

func TestNodeUpdateChecksAndExecutableReplacement(t *testing.T) {
	binary := testNodeUpdateBinary(t)
	checksum := fmt.Sprintf("%x", sha256.Sum256(binary))
	platform := runtime.GOOS + "/" + runtime.GOARCH
	old := append(bytes.Clone(binary), []byte("old binary marker")...)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/api/v1/machines/machine-1/node-releases/dev-2/binary/"+platform &&
			req.URL.Path != "/api/v1/machines/machine-1/node-releases/dev-20/binary/"+platform {
			t.Errorf("unexpected download path %s", req.URL.Path)
		}
		if req.Header.Get("Authorization") != "Bearer node-fixture-token" {
			t.Error("missing Node credential")
		}
		w.Header().Set("X-Checksum-SHA256", checksum)
		_, _ = w.Write(binary)
	}))
	defer upstream.Close()
	store := &Store{data: diskState{MachineID: "machine-1", NodeToken: "node-fixture-token"}}

	for _, tc := range []struct {
		name, checksum, wantError string
		exitFailure, busy         bool
	}{
		{name: "checksum mismatch", checksum: strings.Repeat("0", 64), wantError: "SHA-256"},
		{name: "version command failure", checksum: checksum, wantError: "self-test failed", exitFailure: true},
		{name: "version mismatch", checksum: checksum, wantError: "did not report"},
		{name: "busy", checksum: checksum, wantError: "busy", busy: true},
		{name: "replace running binary", checksum: checksum},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AIB_TEST_FAIL_VERSION", "")
			if tc.exitFailure {
				t.Setenv("AIB_TEST_FAIL_VERSION", "1")
			}
			exe := filepath.Join(t.TempDir(), "node.exe")
			if err := os.WriteFile(exe, old, 0755); err != nil {
				t.Fatal(err)
			}
			r := &Runtime{client: NewClient(upstream.URL, store)}
			if tc.busy {
				r.sessions = map[string]*ownedSession{"active": {ready: true, busy: true}}
			}
			version := "dev-2"
			if tc.name == "version mismatch" {
				version = "dev-20"
			}
			if tc.wantError == "" {
				r.sessions = map[string]*ownedSession{"idle": {ready: true}}
				cmd := exec.CommandContext(t.Context(), exe)
				stdin, err := cmd.StdinPipe()
				if err != nil {
					t.Fatal(err)
				}
				stdout, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				defer func() {
					_ = stdin.Close()
					if err := cmd.Wait(); err != nil {
						t.Error(err)
					}
				}()
				if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || strings.TrimSpace(line) != "ready" {
					t.Fatalf("original executable did not start: %q %v", line, err)
				}
			}
			err := r.installNodeUpdate(t.Context(), exe, selfUpdatePayload{version: version, platform: platform, checksum: tc.checksum, size: int64(len(binary)), guardIdle: true})
			data, readErr := os.ReadFile(exe)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if _, statErr := os.Stat(exe + ".update.tmp"); !os.IsNotExist(statErr) {
				t.Fatalf("temporary binary still exists: %v", statErr)
			}
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || !bytes.Equal(data, old) {
					t.Fatalf("unexpected rejection: %v, original preserved=%t", err, bytes.Equal(data, old))
				}
				return
			}
			if err != nil || !bytes.Equal(data, binary) {
				t.Fatalf("replacement failed: %v", err)
			}
			backupName := exe + ".bak"
			if runtime.GOOS == "windows" {
				backupName = exe + ".old"
			}
			backup, err := os.ReadFile(backupName)
			if err != nil || !bytes.Equal(backup, old) {
				t.Fatalf("previous binary was not backed up: %v", err)
			}
			if err := checkNodeUpdateVersion(t.Context(), exe, version); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNodeSelfUpdateAcknowledgesBeforeRestart(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var result map[string]any
		if req.URL.Path != "/api/v1/machines/machine-1/commands/update-1/result" || json.NewDecoder(req.Body).Decode(&result) != nil ||
			result["ok"] != true || result["restarting"] != true || result["version"] != "dev-2" {
			t.Errorf("invalid self_update receipt: %s %v", req.URL.Path, result)
		}
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer upstream.Close()
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Enroll("machine-1", "node-fixture-token"); err != nil {
		t.Fatal(err)
	}
	c := Command{ID: "update-1", MachineID: "machine-1", Type: "self_update"}
	if _, err := store.Begin(c, fmt.Sprintf("%x", sha256.Sum256([]byte(c.ID)))); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	restart := make(chan struct{})
	r := &Runtime{ctx: ctx, stopForUpdate: func() { close(restart) }, store: store, fatal: make(chan error, 1)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.completeSelfUpdate(c, "dev-2", nil)
	}()
	defer func() { stop(); <-done }()
	path := "/machines/machine-1/commands/update-1/result"
	deadline := time.After(3 * time.Second)
	for !store.hasPendingDelivery(path) {
		select {
		case <-deadline:
			t.Fatal("success receipt was never queued")
		case err := <-r.fatal:
			t.Fatal(err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	select {
	case <-restart:
		t.Fatal("Node requested restart before Controller acknowledged its result")
	case <-time.After(550 * time.Millisecond):
	}
	client := NewClient(upstream.URL, store)
	if sent, err := client.FlushOne(ctx); err != nil || !sent {
		t.Fatalf("flush result = %t, %v", sent, err)
	}
	select {
	case <-restart:
	case <-time.After(3 * time.Second):
		t.Fatal("restart was not requested after result acknowledgement")
	}
}

func TestNodeUpdateEd25519SignatureVerification(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pubHex := hex.EncodeToString(pub)
	t.Setenv("AI_BUILDER_OTA_PUBLIC_KEY", pubHex)

	checksum := fmt.Sprintf("%x", sha256.Sum256([]byte("signed-node-binary")))
	platform := runtime.GOOS + "/" + runtime.GOARCH
	size := int64(18)
	msg := canonicalOTASignMessage("v2.1.0", platform, checksum, size)
	sig := hex.EncodeToString(ed25519.Sign(priv, msg))

	// 1. Valid Ed25519 signature succeeds.
	update, err := parseSelfUpdate(map[string]any{
		"version": "v2.1.0", "os": runtime.GOOS, "arch": runtime.GOARCH,
		"sha256": checksum, "size": float64(size), "requireIdle": true, "force": false, "signature": sig,
	})
	if err != nil {
		t.Fatalf("parseSelfUpdate valid signature: %v", err)
	}
	if err := verifyNodeUpdateSignature(update); err != nil {
		t.Fatalf("verifyNodeUpdateSignature valid: %v", err)
	}

	// 2. Unsigned update is rejected when a public key is configured.
	unsigned := update
	unsigned.signature = ""
	if err := verifyNodeUpdateSignature(unsigned); err == nil {
		t.Fatal("expected unsigned update to be rejected when release public key is set")
	}

	// 3. Tampered version/checksum binding is rejected.
	tampered := update
	tampered.version = "v2.1.1"
	if err := verifyNodeUpdateSignature(tampered); err == nil {
		t.Fatal("expected tampered version signature to be rejected")
	}

	// 4. Tampered signature bytes are rejected.
	badSig := update
	badSig.signature = strings.Repeat("00", ed25519.SignatureSize)
	if err := verifyNodeUpdateSignature(badSig); err == nil {
		t.Fatal("expected invalid signature to be rejected")
	}

	// 5. downloadNodeUpdate rejects invalid signature BEFORE issuing any HTTP request.
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Enroll("machine-sig", "node-fixture-token"); err != nil {
		t.Fatal(err)
	}
	client := NewClient(srv.URL, store)
	tmpFile, err := os.CreateTemp(t.TempDir(), "ota-*")
	if err != nil {
		t.Fatal(err)
	}
	defer tmpFile.Close()
	if err := client.downloadNodeUpdate(context.Background(), badSig, tmpFile); err == nil {
		t.Fatal("expected downloadNodeUpdate to reject forged signature")
	}
	if hit {
		t.Fatal("downloadNodeUpdate must reject invalid signature before making any HTTP download request")
	}
}

func TestNodeUpdatePublicKeyPriorityAndFailClosed(t *testing.T) {
	origKey := ReleasePublicKeyHex
	t.Cleanup(func() { ReleasePublicKeyHex = origKey })

	buildPub, buildPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	envPub, envPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	checksum := fmt.Sprintf("%x", sha256.Sum256([]byte("priority-binary")))
	platform := runtime.GOOS + "/" + runtime.GOARCH
	size := int64(15)
	msg := canonicalOTASignMessage("v3.0.0", platform, checksum, size)
	buildSig := hex.EncodeToString(ed25519.Sign(buildPriv, msg))
	envSig := hex.EncodeToString(ed25519.Sign(envPriv, msg))

	// Build-time ReleasePublicKeyHex MUST take precedence over AI_BUILDER_OTA_PUBLIC_KEY.
	ReleasePublicKeyHex = hex.EncodeToString(buildPub)
	t.Setenv("AI_BUILDER_OTA_PUBLIC_KEY", hex.EncodeToString(envPub))
	t.Setenv("AI_BUILDER_REQUIRE_SIGNED_OTA", "")
	if !signedSelfUpdateEnabled() {
		t.Fatal("expected signedSelfUpdateEnabled=true when ReleasePublicKeyHex is valid")
	}
	if err := verifyNodeUpdateSignature(selfUpdatePayload{
		version: "v3.0.0", platform: platform, checksum: checksum, size: size, signature: envSig,
	}); err == nil {
		t.Fatal("environment variable AI_BUILDER_OTA_PUBLIC_KEY must not override compile-time ReleasePublicKeyHex")
	}
	if err := verifyNodeUpdateSignature(selfUpdatePayload{
		version: "v3.0.0", platform: platform, checksum: checksum, size: size, signature: buildSig,
	}); err != nil {
		t.Fatalf("expected signature from compile-time ReleasePublicKeyHex to pass: %v", err)
	}

	// Requiring signed OTA without any configured key must report signedSelfUpdate=false and fail closed.
	ReleasePublicKeyHex = ""
	t.Setenv("AI_BUILDER_OTA_PUBLIC_KEY", "")
	t.Setenv("AI_BUILDER_REQUIRE_SIGNED_OTA", "true")
	if signedSelfUpdateEnabled() {
		t.Fatal("expected signedSelfUpdateEnabled=false without a configured key")
	}
	if err := verifyNodeUpdateSignature(selfUpdatePayload{
		version: "v3.0.0", platform: platform, checksum: checksum, size: size,
	}); err == nil {
		t.Fatal("expected AI_BUILDER_REQUIRE_SIGNED_OTA=true without a key to fail closed")
	}

	// Without key or REQUIRE_SIGNED_OTA, unsigned self-hosted upgrades remain allowed and signedSelfUpdate is false.
	t.Setenv("AI_BUILDER_REQUIRE_SIGNED_OTA", "")
	if signedSelfUpdateEnabled() {
		t.Fatal("expected signedSelfUpdateEnabled=false when unconfigured")
	}
	if err := verifyNodeUpdateSignature(selfUpdatePayload{
		version: "v3.0.0", platform: platform, checksum: checksum, size: size,
	}); err != nil {
		t.Fatalf("expected unsigned self-hosted update to remain compatible when unconfigured: %v", err)
	}
}

func TestSubprocessEnvIsolationAndStatePermissions(t *testing.T) {
	t.Setenv("AI_BUILDER_ENROLLMENT_TOKEN", "enroll-secret-value")
	t.Setenv("AI_BUILDER_NODE_STATE", "/tmp/private-state.json")
	t.Setenv("AIB_SESSION_TOKEN", "asess_inherited_secret")
	t.Setenv("AIB_RUNTIME_RELAY_KEY", "relay_inherited_secret")
	t.Setenv("GIT_SSH_COMMAND", "evil-ssh")
	t.Setenv("UNRELATED_HOST_SECRET", "host-secret-should-not-enter-scripts")

	hasKey := func(env []string, target string) bool {
		for _, entry := range env {
			k, _, _ := strings.Cut(entry, "=")
			if strings.EqualFold(k, target) {
				return true
			}
		}
		return false
	}

	// 1. nonPlatformHostEnv strips AI_BUILDER_* and AIB_*.
	hostEnv := nonPlatformHostEnv()
	for _, forbidden := range []string{"AI_BUILDER_ENROLLMENT_TOKEN", "AI_BUILDER_NODE_STATE", "AIB_SESSION_TOKEN", "AIB_RUNTIME_RELAY_KEY"} {
		if hasKey(hostEnv, forbidden) {
			t.Fatalf("nonPlatformHostEnv leaked %s", forbidden)
		}
	}

	// 2. gitEnvironment strips GIT_*, AI_BUILDER_*, and AIB_*.
	gitEnv := gitEnvironment()
	for _, forbidden := range []string{"AI_BUILDER_ENROLLMENT_TOKEN", "AI_BUILDER_NODE_STATE", "AIB_SESSION_TOKEN", "AIB_RUNTIME_RELAY_KEY", "GIT_SSH_COMMAND"} {
		if hasKey(gitEnv, forbidden) {
			t.Fatalf("gitEnvironment leaked %s", forbidden)
		}
	}

	// 3. nodeSelfTestEnv uses a minimal allowlist without platform or host secrets.
	selfTestEnv := nodeSelfTestEnv()
	for _, forbidden := range []string{"AI_BUILDER_ENROLLMENT_TOKEN", "AI_BUILDER_NODE_STATE", "AIB_SESSION_TOKEN", "UNRELATED_HOST_SECRET"} {
		if hasKey(selfTestEnv, forbidden) {
			t.Fatalf("nodeSelfTestEnv leaked %s", forbidden)
		}
	}

	// 4. scriptProcessEnv keeps only allowlisted OS vars + scoped run AIB_SESSION_TOKEN, never host secrets or nodeToken.
	r := &Runtime{aibPath: filepath.Join(t.TempDir(), "aib")}
	scriptEnv, envErr := r.scriptProcessEnv(scriptLaunch{
		RunID:           "srun_123",
		ProjectID:       "proj_1",
		SessionToken:    "asrun_srun_123.scoped",
		RuntimeEndpoint: "http://127.0.0.1:24000",
		Env: map[string]string{
			"AI_BUILDER_OVERRIDE": "blocked",
			"AIB_FAKE":            "blocked",
			"USER_PARAM":          "ok",
		},
	}, "", t.TempDir())
	if envErr != nil {
		t.Fatal(envErr)
	}
	for _, forbidden := range []string{"AI_BUILDER_ENROLLMENT_TOKEN", "AI_BUILDER_NODE_STATE", "AI_BUILDER_OVERRIDE", "AIB_FAKE", "AIB_RUNTIME_RELAY_KEY", "UNRELATED_HOST_SECRET"} {
		if hasKey(scriptEnv, forbidden) {
			t.Fatalf("scriptProcessEnv leaked %s", forbidden)
		}
	}
	if !hasKey(scriptEnv, "AIB_SESSION_TOKEN") || !hasKey(scriptEnv, "USER_PARAM") {
		t.Fatalf("scriptProcessEnv missing expected scoped env vars: %v", scriptEnv)
	}

	// 5. state.json is persisted with owner-only private file permissions.
	statePath := filepath.Join(t.TempDir(), "state.json")
	store, err := OpenStore(statePath, "https://controller.example.test")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Enroll("machine_perm_1", "node-secret-token-123456"); err != nil {
		store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkPrivateFile(statePath, info); err != nil {
		t.Fatalf("state.json does not satisfy private file check: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatalf("state.json mode = %o, want 0600", info.Mode().Perm())
	}
}
