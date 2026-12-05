package platform

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/BurntSushi/toml"
)

const resourceSyncMaxBytes = 64 << 10
const resourceSyncReceiptLimit = 2048

var syncOpaqueID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
var syncHarnessID = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
var syncBackupFile = regexp.MustCompile(`^backup_[0-9a-f]{32}\.bin$`)
var syncSkillName = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*$`)

type resourceSyncRoots struct{ Home, Codex, Pi string }
type resourceSyncReceipt struct {
	Fingerprint string            `json:"fingerprint"`
	Vendor      string            `json:"vendor"`
	TargetID    string            `json:"targetId"`
	Path        string            `json:"path"`
	Before      string            `json:"before"`
	After       string            `json:"after"`
	BackupID    string            `json:"backupId,omitempty"`
	CreatedAt   time.Time         `json:"createdAt"`
	Pending     bool              `json:"pending,omitempty"`
	Failed      bool              `json:"failed,omitempty"`
	SourceID    string            `json:"sourceId,omitempty"`
	Result      HarnessSyncResult `json:"result"`
}
type resourceSyncDisk struct {
	Version  int                            `json:"version"`
	Receipts map[string]resourceSyncReceipt `json:"receipts"`
}

// ResourceSync journals only hashes, result metadata and opaque backup handles.
// Previous native bytes stay in private local backups, never in command ACKs.
type ResourceSync struct {
	mu      sync.Mutex
	dir     string
	resolve func() (resourceSyncRoots, error)
	now     func() time.Time
	// Tests interrupt a transaction after the durable intent / native replacement.
	fault func(string) error
}

func NewResourceSync(statePath string) (*ResourceSync, error) {
	return newResourceSyncWithResolver(statePath, func() (resourceSyncRoots, error) {
		home, err := os.UserHomeDir()
		if err != nil {
			return resourceSyncRoots{}, errors.New("cannot resolve native user home")
		}
		codex := os.Getenv("CODEX_HOME")
		if codex == "" {
			codex = filepath.Join(home, ".codex")
		}
		pi := os.Getenv("PI_CODING_AGENT_DIR")
		if pi == "" {
			pi = filepath.Join(home, ".pi", "agent")
		}
		codex = syncExpandHome(codex, home)
		pi = syncExpandHome(pi, home)
		return resourceSyncRoots{home, codex, pi}, nil
	})
}

func syncExpandHome(path, home string) string {
	if path == "~" {
		return home
	}
	if strings.HasPrefix(path, "~/") || strings.HasPrefix(path, `~\`) {
		return filepath.Join(home, path[2:])
	}
	return path
}

func newResourceSyncWithResolver(statePath string, resolver func() (resourceSyncRoots, error)) (*ResourceSync, error) {
	if !filepath.IsAbs(statePath) || resolver == nil {
		return nil, errors.New("resource sync requires a private absolute state path")
	}
	s := &ResourceSync{dir: statePath + ".resource-sync", resolve: resolver, now: time.Now}
	if err := syncCheckPath(s.dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return nil, errors.New("cannot create private sync receipts")
	}
	return s, nil
}

func syncHash(raw []byte) string { sum := sha256.Sum256(raw); return hex.EncodeToString(sum[:]) }
func syncValidHash(value string) bool {
	raw, err := hex.DecodeString(value)
	return err == nil && len(raw) == 32 && strings.ToLower(value) == value
}

func decodeSyncRequest(payload map[string]any) (harnessSyncRequest, error) {
	var r harnessSyncRequest
	raw, err := json.Marshal(payload)
	if err != nil || len(raw) > 512<<10 {
		return r, errors.New("resource sync request exceeds the bounded JSON limit")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&r) != nil || !syncOpaqueID.MatchString(r.OperationID) || !syncHarnessID.MatchString(r.HarnessID) {
		return r, errors.New("invalid resource sync request")
	}
	if r.Action != "targets" && r.Action != "preview" && r.Action != "apply" && r.Action != "rollback" {
		return r, errors.New("unsupported resource sync action")
	}
	if len(r.Content) > resourceSyncMaxBytes || !utf8.ValidString(r.Content) || strings.ContainsRune(r.Content, 0) || len(r.ResourceName) > 256 || len(r.Filename) > 128 {
		return r, errors.New("resource content must be UTF-8 text of at most 64 KiB")
	}
	if r.Action == "targets" {
		if r.TargetID != "" || r.Scope != "" || r.Content != "" || r.ContentHash != "" || r.SourceOperationID != "" || r.BackupID != "" {
			return r, errors.New("targets request cannot include file data")
		}
		return r, nil
	}
	if r.Scope != "user" || !syncOpaqueID.MatchString(r.TargetID) {
		return r, errors.New("only an advertised user target is supported")
	}
	if r.Action == "preview" || r.Action == "apply" {
		if !syncValidHash(r.ContentHash) || syncHash([]byte(r.Content)) != r.ContentHash {
			return r, errors.New("resource content hash mismatch")
		}
		if r.Action == "preview" && (r.ExpectedTargetHash != "" || r.SourceOperationID != "" || r.BackupID != "") {
			return r, errors.New("preview cannot include mutation handles")
		}
	} else if r.Content != "" || r.ContentHash != "" || r.ResourceKind != "" || r.Filename != "" || r.ResourceName != "" || !syncOpaqueID.MatchString(r.BackupID) {
		return r, errors.New("rollback requires only an opaque recorded backup")
	}
	if r.Action == "apply" || r.Action == "rollback" {
		if !syncOpaqueID.MatchString(r.SourceOperationID) || (r.ExpectedTargetHash != "absent" && !syncValidHash(r.ExpectedTargetHash)) {
			return r, errors.New("mutation requires an exact source operation and target hash")
		}
	}
	return r, nil
}

func syncVendor(profile HarnessConfig) string {
	base := strings.ToLower(filepath.Base(strings.ReplaceAll(profile.Command, `\`, "/")))
	for _, suffix := range []string{".exe", ".cmd", ".bat"} {
		base = strings.TrimSuffix(base, suffix)
	}
	if profile.Protocol == "codex-app-server" && base == "codex" {
		return "codex"
	}
	if profile.Protocol == "pi-rpc" && base == "pi" {
		return "pi"
	}
	if profile.Protocol == "acp" && base == "agy" {
		return "antigravity"
	}
	return ""
}

func syncTargets(vendor string) []HarnessSyncTarget {
	if vendor == "" {
		return nil
	}
	targets := []HarnessSyncTarget{
		{ID: vendor + "-user-instructions", Label: "User instructions (AGENTS.md)", Scopes: []string{"user"}, Kinds: []string{"text"}, MaxBytes: resourceSyncMaxBytes},
		{ID: vendor + "-user-skills", Label: "User skills (SKILL.md)", Scopes: []string{"user"}, Kinds: []string{"skill"}, MaxBytes: resourceSyncMaxBytes},
	}
	if vendor == "pi" {
		targets = append(targets, HarnessSyncTarget{ID: "pi-user-ui-settings", Label: "User interface preferences (settings.json)", Scopes: []string{"user"}, Kinds: []string{"json"}, MaxBytes: resourceSyncMaxBytes})
	}
	if vendor == "codex" {
		targets = append(targets, HarnessSyncTarget{ID: "codex-user-settings", Label: "User preferences (config.toml)", Scopes: []string{"user"}, Kinds: []string{"text"}, MaxBytes: resourceSyncMaxBytes})
	}
	if vendor == "antigravity" {
		targets = append(targets, HarnessSyncTarget{ID: "antigravity-user-ui-settings", Label: "User UI preferences (settings.json)", Scopes: []string{"user"}, Kinds: []string{"json"}, MaxBytes: resourceSyncMaxBytes})
	}
	return append(targets, syncMCPTarget(vendor))
}

// Incoming fragments accept documented, inert UI preferences only. The merge
// preserves other native fields, including nested values unknown to this Node.
func syncPiSettings(raw []byte) error {
	var settings map[string]json.RawMessage
	if json.Unmarshal(raw, &settings) != nil || settings == nil || len(settings) > 16 {
		return errors.New("UI preferences must be a bounded JSON object")
	}
	for key, value := range settings {
		switch key {
		case "hideThinkingBlock", "showHardwareCursor", "collapseChangelog":
			var v bool
			if json.Unmarshal(value, &v) != nil || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				return errors.New("UI preference requires a boolean")
			}
		case "theme":
			var v string
			if json.Unmarshal(value, &v) != nil || (v != "dark" && v != "light") {
				return errors.New("only built-in dark/light themes are supported for synchronization")
			}
		case "editorPaddingX", "autocompleteMaxVisible":
			var v int
			if json.Unmarshal(value, &v) != nil || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				return errors.New("UI preference requires an integer")
			}
			if key == "editorPaddingX" && (v < 0 || v > 3) || key == "autocompleteMaxVisible" && (v < 3 || v > 20) {
				return errors.New("UI preference is outside the documented range")
			}
		default:
			return errors.New("settings include unsupported fields; only explicit UI preference keys can be synchronized")
		}
	}
	return nil
}

func syncAntigravitySettings(raw []byte) error {
	var settings map[string]json.RawMessage
	if json.Unmarshal(raw, &settings) != nil || settings == nil || len(settings) > 16 {
		return errors.New("Antigravity UI preferences must be a bounded JSON object")
	}
	for key, value := range settings {
		switch key {
		case "notifications", "useTerminalCursor", "clearScrollbackOnResize", "showTips", "showFeedbackSurvey", "hideActiveItems":
			var v bool
			if json.Unmarshal(value, &v) != nil || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				return errors.New("Antigravity UI preference requires a boolean")
			}
		case "colorScheme":
			var v string
			if json.Unmarshal(value, &v) != nil {
				return errors.New("Antigravity colorScheme requires a documented theme")
			}
			switch v {
			case "terminal", "light", "solarized light", "colorblind-friendly light", "dark", "solarized dark", "colorblind-friendly dark", "tokyo night":
			default:
				return errors.New("unsupported Antigravity colorScheme")
			}
		default:
			return errors.New("Antigravity preference contains an unsupported key; permissions, authentication, commands and billing are not synchronized")
		}
	}
	return nil
}

func syncCodexSettings(raw []byte) error {
	var settings map[string]any
	if _, err := toml.Decode(string(raw), &settings); err != nil || settings == nil || len(settings) > 8 {
		return errors.New("Codex preferences must be valid bounded TOML")
	}
	for key, value := range settings {
		switch key {
		case "hide_agent_reasoning", "show_raw_agent_reasoning":
			if _, ok := value.(bool); !ok {
				return errors.New("Codex display preference requires a boolean")
			}
		case "model":
			v, ok := value.(string)
			if !ok || len(v) == 0 || len(v) > 256 || strings.ContainsAny(v, "\x00\r\n") {
				return errors.New("Codex model preference must be a bounded model ID")
			}
		default:
			return errors.New("Codex preference contains an unsupported key; authentication, providers, commands and permissions cannot be synchronized")
		}
	}
	return nil
}

func syncMergeSettings(target string, old, fragment []byte) ([]byte, []string, error) {
	if target != "pi-user-ui-settings" && target != "codex-user-settings" && target != "antigravity-user-ui-settings" {
		return fragment, nil, nil
	}
	var merged map[string]any
	var incoming map[string]any
	if target == "codex-user-settings" {
		merged = map[string]any{}
		if len(old) > 0 {
			if _, err := toml.Decode(string(old), &merged); err != nil {
				return nil, nil, errors.New("existing Codex settings are invalid TOML; repair them in the native editor")
			}
		}
		if _, err := toml.Decode(string(fragment), &incoming); err != nil {
			return nil, nil, errors.New("invalid incoming TOML preferences")
		}
	} else {
		merged = map[string]any{}
		if len(old) > 0 {
			decoder := json.NewDecoder(bytes.NewReader(old))
			decoder.UseNumber()
			if decoder.Decode(&merged) != nil || merged == nil {
				return nil, nil, errors.New("existing native settings are not a valid JSON object")
			}
			var trailing any
			if decoder.Decode(&trailing) != io.EOF {
				return nil, nil, errors.New("existing native settings contain trailing data; repair them in the native editor")
			}
		}
		if json.Unmarshal(fragment, &incoming) != nil {
			return nil, nil, errors.New("invalid incoming JSON preferences")
		}
	}
	keys := []string{}
	for key, value := range incoming {
		merged[key] = value
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var result []byte
	if target == "codex-user-settings" {
		var out bytes.Buffer
		if err := toml.NewEncoder(&out).Encode(merged); err != nil {
			return nil, nil, errors.New("cannot encode merged TOML preferences")
		}
		result = out.Bytes()
	} else {
		var err error
		result, err = json.MarshalIndent(merged, "", "  ")
		if err != nil {
			return nil, nil, errors.New("cannot encode merged JSON preferences")
		}
		result = append(result, '\n')
	}
	if len(result) > resourceSyncMaxBytes {
		return nil, nil, errors.New("merged native settings exceed 64 KiB")
	}
	return result, keys, nil
}

func syncSkill(content string) (string, error) {
	lines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")
	if len(lines) < 4 || lines[0] != "---" {
		return "", errors.New("skill requires name and description frontmatter")
	}
	name, description, closed := "", "", false
	for _, line := range lines[1:] {
		if line == "---" {
			closed = true
			break
		}
		if strings.HasPrefix(line, "name:") {
			if name != "" {
				return "", errors.New("skill name must be unique")
			}
			name = strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "name:")), `"'`)
		}
		if strings.HasPrefix(line, "description:") {
			if description != "" {
				return "", errors.New("skill description must be unique")
			}
			description = strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "description:")), `"'`)
		}
	}
	if !closed || len(name) > 64 || !syncSkillName.MatchString(name) || len(description) == 0 || len(description) > 1024 || description == "|" || description == ">" {
		return "", errors.New("skill requires a lowercase hyphenated name and a single-line description")
	}
	return name, nil
}

func (s *ResourceSync) target(roots resourceSyncRoots, vendor string, r harnessSyncRequest) (string, string, error) {
	advertised := false
	for _, target := range syncTargets(vendor) {
		advertised = advertised || target.ID == r.TargetID
	}
	if !advertised {
		return "", "", errors.New("target is not advertised by this harness")
	}
	root, label := roots.Codex, "$CODEX_HOME"
	if vendor == "pi" {
		root, label = roots.Pi, "$PI_CODING_AGENT_DIR"
	}
	if vendor == "antigravity" {
		root = filepath.Join(roots.Home, ".gemini", "config")
		label = "~/.gemini/config"
	}
	var path string
	switch r.TargetID {
	case vendor + "-user-mcp":
		if r.ResourceKind != "json" || r.Filename != "mcp.json" {
			return "", "", errors.New("HTTP MCP target accepts JSON named mcp.json")
		}
		if _, err := decodeSyncMCP([]byte(r.Content), vendor); err != nil {
			return "", "", err
		}
		switch vendor {
		case "codex":
			path, label = filepath.Join(root, "config.toml"), label+"/config.toml"
		case "pi":
			path, label = filepath.Join(root, "mcp.json"), label+"/mcp.json"
		case "antigravity":
			path, label = filepath.Join(root, "mcp_config.json"), label+"/mcp_config.json"
		default:
			return "", "", errors.New("this harness has no verified HTTP MCP target")
		}
	case "antigravity-user-ui-settings":
		if vendor != "antigravity" || r.ResourceKind != "json" || r.Filename != "settings.json" {
			return "", "", errors.New("Antigravity UI target accepts JSON named settings.json")
		}
		if err := syncAntigravitySettings([]byte(r.Content)); err != nil {
			return "", "", err
		}
		path = filepath.Join(roots.Home, ".gemini", "antigravity-cli", "settings.json")
		label = "~/.gemini/antigravity-cli/settings.json"
	case "codex-user-settings":
		if vendor != "codex" || r.ResourceKind != "text" || r.Filename != "config.toml" {
			return "", "", errors.New("Codex settings target accepts TOML text named config.toml")
		}
		if err := syncCodexSettings([]byte(r.Content)); err != nil {
			return "", "", err
		}
		path = filepath.Join(root, "config.toml")
		label += "/config.toml"
	case "pi-user-ui-settings":
		if vendor != "pi" || r.ResourceKind != "json" || r.Filename != "settings.json" {
			return "", "", errors.New("UI settings target accepts JSON named settings.json")
		}
		if err := syncPiSettings([]byte(r.Content)); err != nil {
			return "", "", err
		}
		path = filepath.Join(root, "settings.json")
		label += "/settings.json"
	case vendor + "-user-instructions":
		if r.ResourceKind != "text" || r.Filename != "AGENTS.md" {
			return "", "", errors.New("instructions target accepts text named AGENTS.md")
		}
		path = filepath.Join(root, "AGENTS.md")
		label += "/AGENTS.md"
	case vendor + "-user-skills":
		if r.ResourceKind != "skill" || r.Filename != "SKILL.md" {
			return "", "", errors.New("skills target accepts a single SKILL.md")
		}
		name, err := syncSkill(r.Content)
		if err != nil {
			return "", "", err
		}
		if vendor == "codex" {
			root = filepath.Join(roots.Home, ".agents", "skills")
			label = "~/.agents/skills"
		} else {
			root = filepath.Join(root, "skills")
			label += "/skills"
		}
		path = filepath.Join(root, name, "SKILL.md")
		label += "/" + name + "/SKILL.md"
	default:
		return "", "", errors.New("target is not advertised by this harness")
	}
	if !filepath.IsAbs(path) {
		return "", "", errors.New("native resource root must be absolute")
	}
	if err := syncCheckPath(path); err != nil {
		return "", "", err
	}
	return path, label, nil
}

// Reject all existing symlink/reparse components, including aliases back into an
// otherwise allowed root. User settings/auth paths cannot be selected indirectly.
func syncCheckPath(path string) error {
	if !filepath.IsAbs(path) {
		return errors.New("native target must be absolute")
	}
	for current := filepath.Clean(path); ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil && !os.IsNotExist(err) {
			return errors.New("cannot inspect native resource path")
		}
		if err == nil && info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
			return errors.New("native resource paths cannot contain symlinks or reparse points")
		}
		parent := filepath.Dir(current)
		if parent == current {
			break
		}
	}
	return nil
}

func syncRead(path string, private bool) ([]byte, string, error) {
	if err := syncCheckPath(path); err != nil {
		return nil, "", err
	}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil, "absent", nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > resourceSyncMaxBytes {
		return nil, "", errors.New("native target must be a regular file of at most 64 KiB")
	}
	if private {
		if err := checkPrivateFile(path, info); err != nil {
			return nil, "", errors.New("sync backup permissions are unsafe")
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, "", errors.New("cannot read native resource")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, resourceSyncMaxBytes+1))
	if err != nil || len(raw) > resourceSyncMaxBytes {
		return nil, "", errors.New("native resource exceeds read limit")
	}
	return raw, syncHash(raw), nil
}

func syncAtomic(path string, raw []byte) error {
	if err := syncCheckPath(path); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return errors.New("cannot create native resource directory")
	}
	if err := syncCheckPath(path); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".resource-sync-*")
	if err != nil {
		return errors.New("cannot stage native resource")
	}
	name := f.Name()
	defer os.Remove(name)
	err = protectPrivateFile(name)
	if err == nil {
		_, err = f.Write(raw)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return errors.New("cannot persist staged native resource")
	}
	if err = syncCheckPath(path); err != nil {
		return err
	}
	if err = os.Rename(name, path); err != nil {
		return errors.New("atomic native resource replacement failed")
	}
	return syncDirectory(filepath.Dir(path))
}

func (s *ResourceSync) load() (resourceSyncDisk, error) {
	disk := resourceSyncDisk{Version: 1, Receipts: map[string]resourceSyncReceipt{}}
	path := filepath.Join(s.dir, "manifest.json")
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return disk, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > 8<<20 {
		return disk, errors.New("invalid private sync manifest")
	}
	if err := checkPrivateFile(path, info); err != nil {
		return disk, errors.New("sync manifest permissions are unsafe")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return disk, errors.New("cannot read sync manifest")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&disk) != nil || disk.Version != 1 || disk.Receipts == nil || len(disk.Receipts) > resourceSyncReceiptLimit {
		return disk, errors.New("invalid versioned sync manifest; preserve it for recovery")
	}
	var trailing any
	if d.Decode(&trailing) != io.EOF {
		return disk, errors.New("invalid trailing data in private sync manifest")
	}
	for id, r := range disk.Receipts {
		if !syncOpaqueID.MatchString(id) || !syncValidHash(r.Fingerprint) || !filepath.IsAbs(r.Path) || (r.Vendor != "codex" && r.Vendor != "pi" && r.Vendor != "antigravity") || (r.Before != "absent" && !syncValidHash(r.Before)) || (r.After != "absent" && !syncValidHash(r.After)) || (r.BackupID != "" && !syncOpaqueID.MatchString(r.BackupID)) {
			return disk, errors.New("invalid sync receipt metadata")
		}
	}
	return disk, nil
}
func (s *ResourceSync) save(disk resourceSyncDisk) error {
	raw, err := json.Marshal(disk)
	if err != nil || len(raw) > 8<<20 {
		return errors.New("sync receipt manifest is full")
	}
	return syncAtomic(filepath.Join(s.dir, "manifest.json"), raw)
}

func (s *ResourceSync) prune(disk *resourceSyncDisk) error {
	changed := false
	for id, receipt := range disk.Receipts {
		if !receipt.Pending && s.now().Sub(receipt.CreatedAt) > 7*24*time.Hour {
			delete(disk.Receipts, id)
			changed = true
		}
	}
	if changed {
		if err := s.save(*disk); err != nil {
			return err
		}
	}
	used := map[string]bool{}
	for _, receipt := range disk.Receipts {
		if receipt.BackupID != "" {
			used[receipt.BackupID+".bin"] = true
		}
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return errors.New("cannot inspect private sync recovery files")
	}
	for _, entry := range entries {
		name := entry.Name()
		backup := syncBackupFile.MatchString(name)
		staged := strings.HasPrefix(name, ".resource-sync-")
		if !staged && (!backup || used[name]) {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			return errors.New("unexpected file in private sync recovery directory")
		}
		if err := os.Remove(filepath.Join(s.dir, name)); err != nil {
			return errors.New("cannot clean an uncommitted private sync file")
		}
	}
	return nil
}

func (s *ResourceSync) Handle(ctx context.Context, profile HarnessConfig, payload map[string]any) (HarnessSyncResult, error) {
	r, err := decodeSyncRequest(payload)
	if err != nil {
		return HarnessSyncResult{}, err
	}
	if r.HarnessID != profile.ID {
		return HarnessSyncResult{}, errors.New("resource sync profile mismatch")
	}
	vendor := syncVendor(profile)
	if vendor == "" {
		return HarnessSyncResult{Action: r.Action, Supported: false, Warnings: []string{"This harness has no verified public resource target in this Node version."}}, nil
	}
	if err := ctx.Err(); err != nil {
		return HarnessSyncResult{}, errors.New("resource sync cancelled")
	}
	if r.Action == "targets" {
		return HarnessSyncResult{Action: r.Action, Supported: true, Targets: syncTargets(vendor)}, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := syncCheckPath(s.dir); err != nil {
		return HarnessSyncResult{}, err
	}
	lease, err := lockState(filepath.Join(s.dir, "receipts.lock"))
	if err != nil {
		return HarnessSyncResult{}, errors.New("resource sync is busy; retry after the current operation")
	}
	defer lease.Close()
	disk, err := s.load()
	if err != nil {
		return HarnessSyncResult{}, err
	}
	roots, err := s.resolve()
	if err != nil {
		return HarnessSyncResult{}, err
	}
	raw, _ := json.Marshal(r)
	fingerprint := syncHash(raw)
	if receipt, ok := disk.Receipts[r.OperationID]; ok {
		if receipt.Fingerprint != fingerprint {
			return HarnessSyncResult{}, errors.New("operation ID was already used for a different sync request")
		}
		if receipt.Pending {
			_, current, readErr := syncRead(receipt.Path, false)
			if readErr != nil {
				return HarnessSyncResult{}, readErr
			}
			if current != receipt.After {
				receipt.Pending = false
				receipt.Failed = true
			} else {
				receipt.Pending = false
			}
			disk.Receipts[r.OperationID] = receipt
			if err := s.save(disk); err != nil {
				return HarnessSyncResult{}, err
			}
		}
		if receipt.Failed {
			return HarnessSyncResult{}, errors.New("interrupted sync did not commit; create a new preview")
		}
		return receipt.Result, nil
	}
	if err := s.prune(&disk); err != nil {
		return HarnessSyncResult{}, err
	}
	if len(disk.Receipts) >= resourceSyncReceiptLimit {
		return HarnessSyncResult{}, errors.New("private sync receipt capacity reached; retain backups and prune expired operations before retrying")
	}
	if r.Action == "rollback" {
		return s.rollback(ctx, &disk, vendor, r, fingerprint)
	}
	path, label, err := s.target(roots, vendor, r)
	if err != nil {
		return HarnessSyncResult{}, err
	}
	old, current, err := syncRead(path, false)
	if err != nil {
		return HarnessSyncResult{}, err
	}
	output, changedKeys, err := syncMergeSettings(r.TargetID, old, []byte(r.Content))
	safeToAutoApply := false
	if r.TargetID == vendor+"-user-mcp" {
		output, safeToAutoApply, err = syncMergeMCP(vendor, old, []byte(r.Content))
		changedKeys = nil
	}
	if err != nil {
		return HarnessSyncResult{}, err
	}
	result := HarnessSyncResult{Action: r.Action, Supported: true, TargetID: r.TargetID, Scope: r.Scope, PathLabel: label, CurrentHash: current, ContentHash: r.ContentHash, CanApply: true, SafeToAutoApply: safeToAutoApply, Summary: "Replace this instruction file", Diff: "Content is intentionally omitted from the device preview; review the cloud editor before applying.", Warnings: []string{"Native harnesses may require a reload or a new conversation to discover changed resources.", "This native user configuration is shared by all profiles using the same Agent and configuration directory on this machine."}}
	result.ResultHash = syncHash(output)
	if current == "absent" {
		result.Summary = "Create this instruction file"
	}
	if r.ResourceKind == "skill" {
		result.SafeToAutoApply = current == "absent" || bytes.Equal(old, output)
		result.Summary = "Save the single-file skill; supporting scripts and attachments are not installed."
		if vendor == "antigravity" {
			result.Warnings = append(result.Warnings, "A same-named skill in a CLI-specific directory can take precedence over this shared skill. Start a new native conversation or use /skills reload to refresh slash commands.")
		}
	}
	if r.TargetID == vendor+"-user-mcp" {
		result.Summary = "Merge the selected HTTP MCP server; preserve other native entries and settings"
		result.Diff = "Only the selected server endpoint and an explicitly supplied bearer token or environment reference are managed. Existing native values are omitted."
		result.Warnings = append(result.Warnings, "HTTP MCP sync does not connect or authenticate. Referenced environment variables must be configured before starting the native Agent; existing conversations are not reloaded.", "The native configuration is parsed and rewritten; formatting and comments may change.")
		if vendor == "antigravity" {
			result.Warnings = append(result.Warnings, "Antigravity HTTP MCP synchronization supports static bearerToken headers, but does not support bearerTokenEnvVar.")
		}
	}
	if changedKeys != nil {
		result.Summary = "Merge the selected native preferences"
		result.Diff = "Set preference keys: " + strings.Join(changedKeys, ", ") + ". All other native keys and nested values are preserved."
		result.Warnings = append(result.Warnings, "Settings are parsed and rewritten: formatting and comments may change; existing values are never sent back to the Controller.")
	}
	if r.Action != "preview" {
		result.SafeToAutoApply = false
	}
	receipt := resourceSyncReceipt{Fingerprint: fingerprint, Vendor: vendor, TargetID: r.TargetID, Path: path, Before: current, After: result.ResultHash, CreatedAt: s.now().UTC(), Result: result}
	if r.Action == "preview" {
		disk.Receipts[r.OperationID] = receipt
		if err := s.save(disk); err != nil {
			return HarnessSyncResult{}, err
		}
		return result, nil
	}
	source, ok := disk.Receipts[r.SourceOperationID]
	if !ok || source.Pending || source.Failed || source.Result.Action != "preview" || source.Vendor != vendor || source.TargetID != r.TargetID || source.Path != path || source.Result.ContentHash != r.ContentHash || source.After != result.ResultHash || source.Before != r.ExpectedTargetHash || s.now().Sub(source.CreatedAt) > 10*time.Minute {
		return HarnessSyncResult{}, errors.New("preview is stale or does not match this exact resource and target")
	}
	if current != r.ExpectedTargetHash {
		return HarnessSyncResult{}, errors.New("native resource changed after preview; refresh the preview")
	}
	for _, v := range disk.Receipts {
		if v.SourceID == r.SourceOperationID && v.Result.Action == "apply" && !v.Failed {
			return HarnessSyncResult{}, errors.New("this preview was already applied")
		}
	}
	backupID := "backup_" + randomID()
	receipt.BackupID = backupID
	receipt.SourceID = r.SourceOperationID
	receipt.Pending = true
	result.AppliedHash = result.ResultHash
	result.BackupID = backupID
	result.CanApply = false
	result.Summary = "Resource saved on the selected device"
	receipt.Result = result
	if current != "absent" {
		if err := syncAtomic(filepath.Join(s.dir, backupID+".bin"), old); err != nil {
			return HarnessSyncResult{}, err
		}
	}
	disk.Receipts[r.OperationID] = receipt
	if err := s.save(disk); err != nil {
		return HarnessSyncResult{}, err
	}
	if err := s.interrupt("intent"); err != nil {
		return HarnessSyncResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return HarnessSyncResult{}, errors.New("resource sync cancelled before replacement")
	}
	_, latest, err := syncRead(path, false)
	if err != nil {
		return HarnessSyncResult{}, err
	}
	if latest != current {
		return HarnessSyncResult{}, errors.New("native resource changed before replacement")
	}
	if err := syncAtomic(path, output); err != nil {
		return HarnessSyncResult{}, err
	}
	if err := s.interrupt("replaced"); err != nil {
		return HarnessSyncResult{}, err
	}
	receipt.Pending = false
	disk.Receipts[r.OperationID] = receipt
	if err := s.save(disk); err != nil {
		return HarnessSyncResult{}, err
	}
	return result, nil
}

func (s *ResourceSync) interrupt(stage string) error {
	if s.fault != nil {
		return s.fault(stage)
	}
	return nil
}

func (s *ResourceSync) rollback(ctx context.Context, disk *resourceSyncDisk, vendor string, r harnessSyncRequest, fingerprint string) (HarnessSyncResult, error) {
	source, ok := disk.Receipts[r.SourceOperationID]
	if !ok || source.Pending || source.Failed || source.Result.Action != "apply" || source.Vendor != vendor || source.TargetID != r.TargetID || source.BackupID != r.BackupID || source.After != r.ExpectedTargetHash || s.now().Sub(source.CreatedAt) > 7*24*time.Hour {
		return HarnessSyncResult{}, errors.New("rollback receipt is missing, expired, or does not match this target")
	}
	for _, v := range disk.Receipts {
		if v.SourceID == r.SourceOperationID && v.Result.Action == "rollback" && !v.Failed {
			return HarnessSyncResult{}, errors.New("this operation was already rolled back")
		}
	}
	_, current, err := syncRead(source.Path, false)
	if err != nil {
		return HarnessSyncResult{}, err
	}
	if current != r.ExpectedTargetHash {
		return HarnessSyncResult{}, errors.New("native resource changed since apply; rollback would overwrite newer changes")
	}
	var old []byte
	if source.Before != "absent" {
		var hash string
		old, hash, err = syncRead(filepath.Join(s.dir, r.BackupID+".bin"), true)
		if err != nil {
			return HarnessSyncResult{}, err
		}
		if hash != source.Before {
			return HarnessSyncResult{}, errors.New("private backup is missing or has changed")
		}
	}
	result := HarnessSyncResult{Action: "rollback", Supported: true, TargetID: r.TargetID, Scope: r.Scope, PathLabel: source.Result.PathLabel, CurrentHash: current, AppliedHash: source.Before, BackupID: r.BackupID, RolledBack: true, Summary: "Previous resource restored on the selected device"}
	receipt := resourceSyncReceipt{Fingerprint: fingerprint, Vendor: vendor, TargetID: r.TargetID, Path: source.Path, Before: current, After: source.Before, BackupID: r.BackupID, CreatedAt: s.now().UTC(), SourceID: r.SourceOperationID, Pending: true, Result: result}
	disk.Receipts[r.OperationID] = receipt
	if err := s.save(*disk); err != nil {
		return HarnessSyncResult{}, err
	}
	if err := s.interrupt("intent"); err != nil {
		return HarnessSyncResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return HarnessSyncResult{}, errors.New("rollback cancelled before replacement")
	}
	_, latest, err := syncRead(source.Path, false)
	if err != nil {
		return HarnessSyncResult{}, err
	}
	if latest != current {
		return HarnessSyncResult{}, errors.New("native resource changed before rollback")
	}
	if source.Before == "absent" {
		if err = os.Remove(source.Path); err != nil {
			return HarnessSyncResult{}, errors.New("cannot remove newly created native resource")
		}
		err = syncDirectory(filepath.Dir(source.Path))
	} else {
		err = syncAtomic(source.Path, old)
	}
	if err != nil {
		return HarnessSyncResult{}, err
	}
	if err := s.interrupt("replaced"); err != nil {
		return HarnessSyncResult{}, err
	}
	receipt.Pending = false
	disk.Receipts[r.OperationID] = receipt
	if err := s.save(*disk); err != nil {
		return HarnessSyncResult{}, err
	}
	return result, nil
}
