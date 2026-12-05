package platform

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
)

var resourceSyncTestHomes sync.Map

func syncFixture(t *testing.T) (*ResourceSync, resourceSyncRoots, HarnessConfig) {
	t.Helper()
	home := t.TempDir()
	roots := resourceSyncRoots{Home: home, Codex: filepath.Join(home, ".codex"), Pi: filepath.Join(home, ".pi", "agent")}
	s, err := newResourceSyncWithResolver(filepath.Join(home, "private", "node.json"), func() (resourceSyncRoots, error) { return roots, nil })
	if err != nil {
		t.Fatal(err)
	}
	resourceSyncTestHomes.Store(s, home)
	t.Cleanup(func() { resourceSyncTestHomes.Delete(s) })
	return s, roots, HarnessConfig{ID: "custom-codex", Protocol: "codex-app-server", Command: "codex"}
}

func TestResourceSyncHTTPMCPStaticBearerPreviewApplyRollback(t *testing.T) {
	const secret = "static-secret-never-disclose"
	for _, vendor := range []string{"codex", "pi", "antigravity"} {
		for _, existing := range []bool{false, true} {
			name := "new"
			if existing {
				name = "existing"
			}
			t.Run(vendor+"/"+name, func(t *testing.T) {
				s, p, path := mcpSyncFixture(t, vendor)
				serversKey, endpointKey, headersKey := "mcpServers", "url", "headers"
				if vendor == "codex" {
					serversKey, headersKey = "mcp_servers", "http_headers"
				} else if vendor == "antigravity" {
					endpointKey = "serverUrl"
				}
				old := `{"mcpServers":{"private":{"command":"keep-command"}}}`
				if existing {
					old = `{"mcpServers":{"private":{"command":"keep-command"},"memory":{"` + endpointKey + `":"https://example/mcp","timeout":15,"headers":{"X-Native":"keep-header","Authorization":"old-secret"}}}}`
				}
				if vendor == "codex" {
					old = "[mcp_servers.private]\ncommand = \"keep-command\"\n"
					if existing {
						old += "[mcp_servers.memory]\nurl = \"https://example/mcp\"\ntimeout = 15\n[mcp_servers.memory.http_headers]\nX-Native = \"keep-header\"\nAuthorization = \"old-secret\"\n"
					}
				}
				if err := syncAtomic(path, []byte(old)); err != nil {
					t.Fatal(err)
				}
				fragment := `{"name":"memory","transport":"http","url":"https://example/mcp","bearerToken":"` + secret + `"}`
				preview := mcpSyncPreview("static-preview", p, fragment)
				view := mustSync(t, s, p, preview)
				if !view.CanApply || view.SafeToAutoApply == existing {
					t.Fatal("static bearer preview reported incorrect apply safety")
				}
				if vendor == "antigravity" && !strings.Contains(strings.Join(view.Warnings, " "), "supports static bearerToken headers, but does not support bearerTokenEnvVar") {
					t.Fatal("Antigravity warning did not describe supported authentication")
				}
				assertSyncFile(t, path, old)
				applied := mustSync(t, s, p, syncApply("static-apply", "static-preview", p, preview, view.CurrentHash))
				if applied.AppliedHash != view.ResultHash {
					t.Fatal("static bearer apply differed from preview")
				}
				entries := readMCPNative(t, vendor, path)[serversKey].(map[string]any)
				entry := entries["memory"].(map[string]any)
				headers := entry[headersKey].(map[string]any)
				if entry[endpointKey] != "https://example/mcp" || headers["Authorization"] != "Bearer "+secret || entries["private"].(map[string]any)["command"] != "keep-command" {
					t.Fatal("static bearer merge lost the endpoint, authentication or unrelated server")
				}
				if existing && (headers["X-Native"] != "keep-header" || entry["timeout"] == nil) {
					t.Fatal("static bearer merge lost unmanaged headers or settings")
				}
				same := mustSync(t, s, p, mcpSyncPreview("static-same", p, fragment))
				if same.SafeToAutoApply == existing {
					t.Fatal("static bearer equivalence did not account for unmanaged fields")
				}
				rolledBack := mustSync(t, s, p, syncRollback("static-rollback", "static-apply", p, applied))
				assertSyncFile(t, path, old)
				for _, result := range []HarnessSyncResult{view, applied, same, rolledBack} {
					metadata, err := json.Marshal(result)
					if err != nil {
						t.Fatal(err)
					}
					if strings.Contains(string(metadata), secret) || strings.Contains(string(metadata), "old-secret") {
						t.Fatal("static bearer token leaked in sync metadata")
					}
				}
			})
		}
	}
}

func TestResourceSyncNativeSettingsMergePreservesOtherValues(t *testing.T) {
	for _, vendor := range []string{"codex", "pi", "antigravity"} {
		t.Run(vendor, func(t *testing.T) {
			s, roots, p := syncFixture(t)
			var path, old, incoming, target, kind, filename string
			switch vendor {
			case "codex":
				path = filepath.Join(roots.Codex, "config.toml")
				old = "model = \"old\"\n# local note\n[mcp_servers.private]\ncommand = \"private-command\"\n[projects.\"/private\"]\ntrust_level = \"trusted\"\n"
				incoming = "model = \"new-model\"\nhide_agent_reasoning = true\n"
				target = "codex-user-settings"
				kind = "text"
				filename = "config.toml"
			case "pi":
				p.Protocol = "pi-rpc"
				p.Command = "pi"
				path = filepath.Join(roots.Pi, "settings.json")
				old = `{"theme":"light","extensions":["private-extension"],"versionSpecific":{"counter":9007199254740993}}`
				incoming = `{"theme":"dark","editorPaddingX":2}`
				target = "pi-user-ui-settings"
				kind = "json"
				filename = "settings.json"
			case "antigravity":
				p.Protocol = "acp"
				p.Command = "agy"
				path = filepath.Join(roots.Home, ".gemini", "antigravity-cli", "settings.json")
				old = `{"notifications":false,"permissions":{"deny":["private-local-rule"]},"futureUI":{"counter":9007199254740993}}`
				incoming = `{"notifications":true,"useTerminalCursor":true}`
				target = "antigravity-user-ui-settings"
				kind = "json"
				filename = "settings.json"
			}
			if err := syncAtomic(path, []byte(old)); err != nil {
				t.Fatal(err)
			}
			preview := syncPreview("settings-preview", p, incoming)
			preview["targetId"] = target
			preview["resourceKind"] = kind
			preview["filename"] = filename
			r := mustSync(t, s, p, preview)
			if !strings.Contains(r.Summary, "Merge") || r.ResultHash == r.ContentHash {
				t.Fatal("settings were not previewed as a full-file merge")
			}
			encoded, _ := json.Marshal(r)
			for _, secret := range []string{"private-command", "private-extension", "private-local-rule"} {
				if strings.Contains(string(encoded), secret) {
					t.Fatal("preview disclosed existing settings")
				}
			}
			applied := mustSync(t, s, p, syncApply("settings-apply", "settings-preview", p, preview, r.CurrentHash))
			if applied.AppliedHash != r.ResultHash {
				t.Fatal("apply differed from preview merged hash")
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if vendor == "codex" {
				var result map[string]any
				if _, err := toml.Decode(string(raw), &result); err != nil {
					t.Fatal(err)
				}
				if result["model"] != "new-model" || result["mcp_servers"].(map[string]any)["private"].(map[string]any)["command"] != "private-command" {
					t.Fatalf("TOML merge lost native fields: %s", raw)
				}
			} else if vendor == "pi" {
				if !strings.Contains(string(raw), "private-extension") || !strings.Contains(string(raw), "9007199254740993") || !strings.Contains(string(raw), `"dark"`) {
					t.Fatal("Pi merge changed unrelated values")
				}
			} else if !strings.Contains(string(raw), "private-local-rule") || !strings.Contains(string(raw), "9007199254740993") {
				t.Fatal("Antigravity merge changed unrelated settings")
			}
			mustSync(t, s, p, syncRollback("settings-rollback", "settings-apply", p, applied))
			assertSyncFile(t, path, old)
			bad := syncPreview("bad-settings", p, incoming)
			bad["targetId"] = target
			bad["resourceKind"] = kind
			bad["filename"] = filename
			if vendor == "codex" {
				bad["content"] = "model = \"new\"\nnotify = [\"execute-this\"]\n"
			} else if vendor == "pi" {
				bad["content"] = `{"theme":"dark","extensions":["unapproved-code"]}`
			} else {
				bad["content"] = `{"notifications":true,"toolPermission":"always-proceed"}`
			}
			bad["contentHash"] = syncHash([]byte(bad["content"].(string)))
			if _, err := s.Handle(context.Background(), p, bad); err == nil {
				t.Fatal("unsupported incoming settings were silently ignored")
			}
			assertSyncFile(t, path, old)
		})
	}
}

func TestResourceSyncProfileIdentityAndHomeExpansion(t *testing.T) {
	s, roots, p := syncFixture(t)
	p.ID = "codex.main"
	result := mustSync(t, s, p, syncPayload("targets", "targets", p))
	if !result.Supported {
		t.Fatal("legal dotted custom profile rejected")
	}
	for _, value := range []string{"~", "~/custom", `~\custom`} {
		expanded := syncExpandHome(value, roots.Home)
		rel, err := filepath.Rel(roots.Home, expanded)
		if err != nil || strings.HasPrefix(rel, "..") {
			t.Fatal("home override expansion escaped fake home")
		}
	}
	if got := syncExpandHome("relative", roots.Home); got != "relative" {
		t.Fatal("relative override was silently guessed")
	}
	// The content budget counts UTF-8 bytes, independently of JSON escaping.
	mustSync(t, s, p, syncPreview("escaped-max-content", p, strings.Repeat("\"", resourceSyncMaxBytes)))
}

func TestResourceSyncPublicSkillTargetsAndStrictNativeJSON(t *testing.T) {
	for _, vendor := range []string{"codex", "antigravity"} {
		t.Run(vendor, func(t *testing.T) {
			s, roots, p := syncFixture(t)
			target := "codex-user-skills"
			path := filepath.Join(roots.Home, ".agents", "skills", "review-code", "SKILL.md")
			if vendor == "antigravity" {
				p.Command = "agy"
				p.Protocol = "acp"
				target = "antigravity-user-skills"
				path = filepath.Join(roots.Home, ".gemini", "config", "skills", "review-code", "SKILL.md")
			}
			content := "---\nname: review-code\ndescription: Review submitted code.\n---\nReview carefully.\n"
			preview := syncPreview("preview", p, content)
			preview["targetId"] = target
			preview["resourceKind"] = "skill"
			preview["filename"] = "SKILL.md"
			r := mustSync(t, s, p, preview)
			applied := mustSync(t, s, p, syncApply("apply", "preview", p, preview, r.CurrentHash))
			assertSyncFile(t, path, content)
			mustSync(t, s, p, syncRollback("rollback", "apply", p, applied))
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatal("created public skill not removed by rollback")
			}
		})
	}
	for _, existing := range []string{`{} {"another":true}`, `{} trailing`, "// JSONC requires native repair\n{}"} {
		if _, _, err := syncMergeSettings("pi-user-ui-settings", []byte(existing), []byte(`{"theme":"dark"}`)); err == nil {
			t.Fatal("invalid native JSON was silently rewritten")
		}
	}
	if err := syncPiSettings([]byte(`{"editorPaddingX":null}`)); err == nil {
		t.Fatal("null preference accepted as a typed integer")
	}
}

func TestResourceSyncBackupIntegrityCancellationAndExpiredCleanup(t *testing.T) {
	s, roots, p := syncFixture(t)
	path := filepath.Join(roots.Codex, "AGENTS.md")
	if err := syncAtomic(path, []byte("original")); err != nil {
		t.Fatal(err)
	}
	preview := syncPreview("preview", p, "updated")
	r := mustSync(t, s, p, preview)
	applied := mustSync(t, s, p, syncApply("apply", "preview", p, preview, r.CurrentHash))
	backup := filepath.Join(s.dir, applied.BackupID+".bin")
	if err := syncAtomic(backup, []byte("tampered")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle(context.Background(), p, syncRollback("rollback", "apply", p, applied)); err == nil {
		t.Fatal("tampered backup restored")
	}
	assertSyncFile(t, path, "updated")
	preview2 := syncPreview("preview2", p, "never commit")
	r2 := mustSync(t, s, p, preview2)
	request := syncApply("cancelled", "preview2", p, preview2, r2.CurrentHash)
	ctx, cancel := context.WithCancel(context.Background())
	s.fault = func(stage string) error {
		if stage == "intent" {
			cancel()
		}
		return nil
	}
	assertSyncTestTarget(t, s, p, request)
	if _, err := s.Handle(ctx, p, request); err == nil {
		t.Fatal("cancelled precommit apply succeeded")
	}
	assertSyncFile(t, path, "updated")
	s.fault = nil
	// Resolve the interrupted intent without writing, then expire closed receipts.
	if _, err := s.Handle(context.Background(), p, request); err == nil {
		t.Fatal("uncommitted request retried silently")
	}
	if err := syncAtomic(filepath.Join(s.dir, "backup_"+strings.Repeat("a", 32)+".bin"), []byte("orphan")); err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return time.Now().Add(8 * 24 * time.Hour) }
	mustSync(t, s, p, syncPreview("fresh", p, "later"))
	if _, err := os.Stat(backup); !os.IsNotExist(err) {
		t.Fatal("expired unreferenced backup not pruned")
	}
	if _, err := os.Stat(filepath.Join(s.dir, "backup_"+strings.Repeat("a", 32)+".bin")); !os.IsNotExist(err) {
		t.Fatal("uncommitted orphan backup not recovered")
	}
}
func syncPayload(id, action string, p HarnessConfig) map[string]any {
	return map[string]any{"operationId": id, "action": action, "harnessId": p.ID}
}
func syncPreview(id string, p HarnessConfig, content string) map[string]any {
	m := syncPayload(id, "preview", p)
	m["targetId"] = "codex-user-instructions"
	m["scope"] = "user"
	m["resourceKind"] = "text"
	m["resourceName"] = "Instructions"
	m["filename"] = "AGENTS.md"
	m["content"] = content
	m["contentHash"] = syncHash([]byte(content))
	return m
}
func syncApply(id, source string, p HarnessConfig, preview map[string]any, hash string) map[string]any {
	m := map[string]any{}
	for k, v := range preview {
		m[k] = v
	}
	m["operationId"] = id
	m["action"] = "apply"
	m["sourceOperationId"] = source
	m["expectedTargetHash"] = hash
	return m
}
func syncRollback(id, source string, p HarnessConfig, result HarnessSyncResult) map[string]any {
	m := syncPayload(id, "rollback", p)
	m["targetId"] = result.TargetID
	m["scope"] = "user"
	m["sourceOperationId"] = source
	m["backupId"] = result.BackupID
	m["expectedTargetHash"] = result.AppliedHash
	return m
}
func mustSync(t *testing.T, s *ResourceSync, p HarnessConfig, m map[string]any) HarnessSyncResult {
	t.Helper()
	assertSyncTestTarget(t, s, p, m)
	r, err := s.Handle(context.Background(), p, m)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func assertSyncTestTarget(t *testing.T, s *ResourceSync, p HarnessConfig, m map[string]any) {
	t.Helper()
	if stringValue(m, "action") != "apply" {
		return
	}
	home, ok := resourceSyncTestHomes.Load(s)
	if !ok {
		t.Fatal("apply test missing an explicit fake home guard")
	}
	request, err := decodeSyncRequest(m)
	if err != nil {
		return
	}
	roots, err := s.resolve()
	if err != nil {
		t.Fatal(err)
	}
	path, _, err := s.target(roots, syncVendor(p), request)
	if err != nil {
		return
	}
	rel, err := filepath.Rel(home.(string), path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		t.Fatalf("refusing test write outside fake home: %s", path)
	}
}
func assertSyncFile(t *testing.T, path, want string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil || string(raw) != want {
		t.Fatalf("native file: %q %v; want %q", raw, err, want)
	}
}

func TestResourceSyncPreviewApplyRollbackAndRestart(t *testing.T) {
	s, roots, p := syncFixture(t)
	path := filepath.Join(roots.Codex, "AGENTS.md")
	if err := syncAtomic(path, []byte("old private instruction")); err != nil {
		t.Fatal(err)
	}
	preview := syncPreview("preview1", p, "new instruction")
	r := mustSync(t, s, p, preview)
	assertSyncFile(t, path, "old private instruction")
	encoded, _ := json.Marshal(r)
	if strings.Contains(string(encoded), "old private instruction") {
		t.Fatal("preview leaks old native content")
	}
	apply := syncApply("apply1", "preview1", p, preview, r.CurrentHash)
	applied := mustSync(t, s, p, apply)
	assertSyncFile(t, path, "new instruction")
	if applied.BackupID == "" || applied.AppliedHash != syncHash([]byte("new instruction")) {
		t.Fatal("missing apply receipt")
	}
	s2, err := newResourceSyncWithResolver(strings.TrimSuffix(s.dir, ".resource-sync"), s.resolve)
	if err != nil {
		t.Fatal(err)
	}
	resourceSyncTestHomes.Store(s2, roots.Home)
	t.Cleanup(func() { resourceSyncTestHomes.Delete(s2) })
	replayed := mustSync(t, s2, p, apply)
	if replayed.BackupID != applied.BackupID {
		t.Fatal("duplicate apply created a new backup")
	}
	manifest, err := os.ReadFile(filepath.Join(s.dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(manifest), "old private instruction") || strings.Contains(string(manifest), "new instruction") {
		t.Fatal("manifest persisted content")
	}
	changed := syncApply("apply1", "preview1", p, syncPreview("unused", p, "different"), r.CurrentHash)
	if _, err := s2.Handle(context.Background(), p, changed); err == nil {
		t.Fatal("changed replay accepted")
	}
	rolled := mustSync(t, s2, p, syncRollback("rollback1", "apply1", p, applied))
	if !rolled.RolledBack || rolled.AppliedHash != r.CurrentHash {
		t.Fatal("bad rollback result")
	}
	assertSyncFile(t, path, "old private instruction")
	// Replaying an already completed apply after rollback cannot overwrite it.
	mustSync(t, s2, p, apply)
	assertSyncFile(t, path, "old private instruction")
}

func TestResourceSyncCreatedSkillRollbackAndTargetIsolation(t *testing.T) {
	s, roots, p := syncFixture(t)
	p = HarnessConfig{ID: "personal-pi", Protocol: "pi-rpc", Command: "pi.cmd"}
	targets := mustSync(t, s, p, syncPayload("targets", "targets", p))
	if len(targets.Targets) != 4 || targets.Targets[1].ID != "pi-user-skills" {
		t.Fatal("incorrect Pi targets")
	}
	content := "---\nname: review-code\ndescription: Review submitted code.\n---\nReview carefully.\n"
	preview := syncPreview("preview", p, content)
	preview["targetId"] = "pi-user-skills"
	preview["resourceKind"] = "skill"
	preview["filename"] = "SKILL.md"
	r := mustSync(t, s, p, preview)
	if r.CurrentHash != "absent" {
		t.Fatal("wrong absent baseline")
	}
	applied := mustSync(t, s, p, syncApply("apply", "preview", p, preview, "absent"))
	path := filepath.Join(roots.Pi, "skills", "review-code", "SKILL.md")
	assertSyncFile(t, path, content)
	rolled := mustSync(t, s, p, syncRollback("rollback", "apply", p, applied))
	if rolled.AppliedHash != "absent" {
		t.Fatal("created skill rollback needs absence marker")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("new skill still exists")
	}
	unknown := HarnessConfig{ID: "pi", Protocol: "acp", Command: "antigravity"}
	u := mustSync(t, s, unknown, syncPayload("unknown", "targets", unknown))
	if u.Supported || len(u.Warnings) == 0 {
		t.Fatal("unknown public paths invented")
	}
	wrong := syncPreview("cross-target", p, content)
	if _, err := s.Handle(context.Background(), p, wrong); err == nil {
		t.Fatal("Codex target accepted for Pi")
	}
}

func TestResourceSyncRejectsConcurrentEditsAndStalePreview(t *testing.T) {
	s, roots, p := syncFixture(t)
	path := filepath.Join(roots.Codex, "AGENTS.md")
	preview := syncPreview("preview", p, "requested")
	r := mustSync(t, s, p, preview)
	if err := syncAtomic(path, []byte("external")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle(context.Background(), p, syncApply("apply", "preview", p, preview, r.CurrentHash)); err == nil {
		t.Fatal("CAS accepted external edit")
	}
	assertSyncFile(t, path, "external")
	r2 := mustSync(t, s, p, syncPreview("preview2", p, "requested"))
	applied := mustSync(t, s, p, syncApply("apply2", "preview2", p, syncPreview("unused", p, "requested"), r2.CurrentHash))
	if err := syncAtomic(path, []byte("newer external")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle(context.Background(), p, syncRollback("rollback", "apply2", p, applied)); err == nil {
		t.Fatal("rollback overwrote external edit")
	}
	assertSyncFile(t, path, "newer external")
	mustSync(t, s, p, syncPreview("old-preview", p, "outdated"))
	s.now = func() time.Time { return time.Now().Add(11 * time.Minute) }
	if _, err := s.Handle(context.Background(), p, syncApply("expired", "old-preview", p, syncPreview("unused", p, "outdated"), syncHash([]byte("newer external")))); err == nil {
		t.Fatal("expired preview accepted")
	}
}

func TestResourceSyncBoundsPathsAndCancellation(t *testing.T) {
	s, roots, p := syncFixture(t)
	cases := []func(map[string]any){
		func(m map[string]any) { m["filename"] = "../auth.json" },
		func(m map[string]any) { m["targetId"] = "../../auth" },
		func(m map[string]any) { m["scope"] = "workspace" },
		func(m map[string]any) { m["contentHash"] = strings.Repeat("0", 64) },
		func(m map[string]any) {
			m["content"] = strings.Repeat("x", 65537)
			m["contentHash"] = syncHash([]byte(m["content"].(string)))
		},
		func(m map[string]any) { m["nativePath"] = "/tmp/auth.json" },
		func(m map[string]any) { m["harnessId"] = "another-profile" },
	}
	for i, mutate := range cases {
		m := syncPreview("bad", p, "content")
		mutate(m)
		if _, err := s.Handle(context.Background(), p, m); err == nil {
			t.Fatalf("invalid boundary %d accepted", i)
		}
	}
	for _, name := range []string{"../auth", "Bad Name", "a--b", "-a", "a-", strings.Repeat("a", 65)} {
		m := syncPreview("bad-skill", p, "---\nname: "+name+"\ndescription: example\n---\ntext")
		m["targetId"] = "codex-user-skills"
		m["resourceKind"] = "skill"
		m["filename"] = "SKILL.md"
		if _, err := s.Handle(context.Background(), p, m); err == nil {
			t.Fatalf("unsafe skill %q accepted", name)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Handle(ctx, p, syncPreview("cancel", p, "content")); err == nil {
		t.Fatal("cancelled preview accepted")
	}
	if _, err := os.Stat(filepath.Join(roots.Codex, "AGENTS.md")); !os.IsNotExist(err) {
		t.Fatal("invalid request wrote native file")
	}
}

func TestResourceSyncCrashJournalBeforeAndAfterReplacement(t *testing.T) {
	for _, stage := range []string{"intent", "replaced"} {
		t.Run(stage, func(t *testing.T) {
			s, roots, p := syncFixture(t)
			preview := syncPreview("preview", p, "recoverable")
			mustSync(t, s, p, preview)
			apply := syncApply("apply", "preview", p, preview, "absent")
			s.fault = func(actual string) error {
				if actual == stage {
					return errors.New("injected process interruption")
				}
				return nil
			}
			assertSyncTestTarget(t, s, p, apply)
			if _, err := s.Handle(context.Background(), p, apply); err == nil {
				t.Fatal("fault was not reached")
			}
			s2, err := newResourceSyncWithResolver(strings.TrimSuffix(s.dir, ".resource-sync"), s.resolve)
			if err != nil {
				t.Fatal(err)
			}
			resourceSyncTestHomes.Store(s2, roots.Home)
			t.Cleanup(func() { resourceSyncTestHomes.Delete(s2) })
			assertSyncTestTarget(t, s2, p, apply)
			r, err := s2.Handle(context.Background(), p, apply)
			if stage == "intent" {
				if err == nil {
					t.Fatal("uncommitted transaction reported success")
				}
				if _, err := os.Stat(filepath.Join(roots.Codex, "AGENTS.md")); !os.IsNotExist(err) {
					t.Fatal("precommit crash changed target")
				}
			} else {
				if err != nil || r.AppliedHash != syncHash([]byte("recoverable")) {
					t.Fatalf("committed recovery: %+v %v", r, err)
				}
				assertSyncFile(t, filepath.Join(roots.Codex, "AGENTS.md"), "recoverable")
				mustSync(t, s2, p, syncRollback("rollback", "apply", p, r))
			}
		})
	}
}

func TestResourceSyncSymlinkAndCorruptReceiptPreserveFiles(t *testing.T) {
	s, roots, p := syncFixture(t)
	outside := t.TempDir()
	if err := os.MkdirAll(roots.Codex, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(roots.Codex, "AGENTS.md")
	outsideFile := filepath.Join(outside, "auth.json")
	if err := os.WriteFile(outsideFile, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, link); err == nil {
		if _, err := s.Handle(context.Background(), p, syncPreview("symlink", p, "new")); err == nil {
			t.Fatal("symlink target accepted")
		}
		assertSyncFile(t, outsideFile, "private")
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
	} else {
		t.Log("OS does not permit symlink creation; remaining corruption case still runs")
	}
	if err := syncAtomic(filepath.Join(s.dir, "manifest.json"), []byte(`{"version":99,"receipts":{}}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle(context.Background(), p, syncPreview("corrupt", p, "new")); err == nil {
		t.Fatal("corrupt private receipt store reset")
	}
}
