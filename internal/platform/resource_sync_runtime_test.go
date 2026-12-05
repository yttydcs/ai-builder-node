package platform

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func runtimeSyncFixture(t *testing.T) (*Runtime, resourceSyncRoots, HarnessConfig) {
	t.Helper()
	engine, roots, _ := syncFixture(t)
	executable := filepath.Join(t.TempDir(), "codex.exe")
	if err := os.WriteFile(executable, []byte("explicit never-executed fixture"), 0755); err != nil {
		t.Fatal(err)
	}
	profile := HarnessConfig{ID: "codex.main", Name: "Explicit fixture", Protocol: "codex-app-server", Command: executable}
	cfg := Config{ControllerURL: "http://127.0.0.1:24000", Name: "resource fixture", Roots: []string{t.TempDir()}, Capacity: 2, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}
	r, err := NewRuntime(cfg, filepath.Join(t.TempDir(), "private", "node-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err = r.store.Enroll("fixture-machine", "fixture-token"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx = ctx
	r.resourceSync = engine
	t.Cleanup(func() { cancel(); r.wg.Wait(); _ = r.store.Close() })
	return r, roots, profile
}

func executeRuntimeSync(t *testing.T, r *Runtime, payload map[string]any) HarnessSyncResult {
	t.Helper()
	command := Command{ID: stringValue(payload, "operationId"), MachineID: "fixture-machine", Type: "harness_sync", Payload: payload}
	if err := r.dispatch(command); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		r.store.mu.Lock()
		record := r.store.data.Commands[command.ID]
		r.store.mu.Unlock()
		if record.Complete {
			if !boolValue(record.Result, "ok") {
				t.Fatalf("resource operation failed: %s", stringValue(record.Result, "error"))
			}
			if _, ok := record.Result["data"]; ok {
				t.Fatal("sync reused the inspection result field")
			}
			raw, _ := json.Marshal(record.Result["syncResult"])
			var result HarnessSyncResult
			if json.Unmarshal(raw, &result) != nil || result.Action != stringValue(payload, "action") {
				t.Fatal("invalid typed sync ACK")
			}
			return result
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("resource worker did not complete")
	return HarnessSyncResult{}
}

func TestResourceSyncRuntimeFlowAndCatalogInvalidation(t *testing.T) {
	r, roots, profile := runtimeSyncFixture(t)
	// The resolver, not process HOME, owns every native target in this test.
	target := filepath.Join(roots.Codex, "AGENTS.md")
	rel, err := filepath.Rel(roots.Home, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		t.Fatal("fixture target escaped fake home")
	}
	resolved, err := r.profile(profile.ID)
	if err != nil {
		t.Fatal(err)
	}
	key := catalogKey(resolved, r.cfg.Roots[0], "", "")
	old := emptyInspection("catalog")
	old.HarnessKey = "codex-app-server:codex"
	old.Models = []NativeModel{{ID: "native-model", Name: "Native model"}}
	old.Catalog = &CatalogMetadata{State: "ready", FetchedAt: "2026-11-28T00:00:00Z", ModelID: "native-model"}
	r.saveCatalog(key, old)
	other := old
	other.HarnessKey = "pi-rpc:pi"
	r.saveCatalog("unrelated-pi", other)
	r.saveCatalog("same-vendor-custom-profile", old)
	active := &unsafeConfigurationAdapter{}
	r.sessions["active-conversation"] = &ownedSession{adapter: active, ready: true, harnessID: profile.ID, cwd: r.cfg.Roots[0]}
	targets := executeRuntimeSync(t, r, map[string]any{"operationId": "runtime-targets", "action": "targets", "harnessId": profile.ID})
	if !targets.Supported || len(targets.Targets) != 4 || !boolValue(r.machinePayload(), "resourceSync") || !boolValue(r.machinePayload(), "sessionConfig") {
		t.Fatal("runtime omitted real sync/native capability")
	}
	const content = "Private fixture instructions; this marker must never appear in Node command state."
	preview := map[string]any{"operationId": "runtime-preview", "action": "preview", "harnessId": profile.ID, "targetId": "codex-user-instructions", "scope": "user", "resourceKind": "text", "resourceName": "Fixture", "filename": "AGENTS.md", "content": content, "contentHash": syncHash([]byte(content))}
	view := executeRuntimeSync(t, r, preview)
	if !view.CanApply || view.CurrentHash != "absent" {
		t.Fatal("preview was not an absent-file dry run")
	}
	if _, err = os.Stat(target); !os.IsNotExist(err) {
		t.Fatal("preview wrote the native target")
	}
	if cached, _ := r.cachedCatalog(key); cached.Catalog.State != "ready" {
		t.Fatal("read-only preview invalidated the catalog")
	}
	apply := syncApply("runtime-apply", "runtime-preview", profile, preview, view.CurrentHash)
	applied := executeRuntimeSync(t, r, apply)
	if applied.AppliedHash != view.ResultHash || applied.BackupID == "" {
		t.Fatal("apply did not confirm its predicted result/backup")
	}
	if raw, err := os.ReadFile(target); err != nil || string(raw) != content {
		t.Fatal("fake native target was not written correctly")
	}
	for _, cacheKey := range []string{key, "same-vendor-custom-profile"} {
		cached, _ := r.cachedCatalog(cacheKey)
		if cached.Catalog.State != "stale" || cached.Catalog.FetchedAt != old.Catalog.FetchedAt || cached.Models[0].ID != "native-model" {
			t.Fatal("successful apply lost last-good catalog choices")
		}
	}
	if cached, _ := r.cachedCatalog("unrelated-pi"); cached.Catalog.State != "ready" {
		t.Fatal("unrelated vendor catalog was changed")
	}
	if active.closed || r.sessions["active-conversation"] == nil {
		t.Fatal("sync touched an active native adapter")
	}
	r.saveCatalog(key, old)
	rollback := map[string]any{"operationId": "runtime-rollback", "action": "rollback", "harnessId": profile.ID, "targetId": "codex-user-instructions", "scope": "user", "sourceOperationId": "runtime-apply", "backupId": applied.BackupID, "expectedTargetHash": applied.AppliedHash}
	rolledBack := executeRuntimeSync(t, r, rollback)
	if !rolledBack.RolledBack || rolledBack.AppliedHash != "absent" {
		t.Fatal("absence rollback was not confirmed")
	}
	if _, err = os.Stat(target); !os.IsNotExist(err) {
		t.Fatal("absence rollback retained the native file")
	}
	if cached, _ := r.cachedCatalog(key); cached.Catalog.State != "stale" {
		t.Fatal("successful rollback did not invalidate the catalog")
	}
	raw, err := os.ReadFile(r.store.path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), content) {
		t.Fatal("plaintext resource content entered Node command state/outbox")
	}
}

func TestResourceSyncRuntimeRejectsForeignOperationIdentity(t *testing.T) {
	r, _, profile := runtimeSyncFixture(t)
	if _, err := r.harnessSync(Command{ID: "different-operation", Payload: map[string]any{"operationId": "original-operation", "action": "targets", "harnessId": profile.ID}}); err == nil {
		t.Fatal("operation ID was not bound to command ID")
	}
	if err := r.dispatch(Command{ID: "invalid-session-command", MachineID: "fixture-machine", SessionID: "native-session", Type: "harness_sync", Payload: map[string]any{}}); err == nil {
		t.Fatal("resource sync accepted a conversation identity")
	}
}
