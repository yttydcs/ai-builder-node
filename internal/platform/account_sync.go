package platform

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type accountSyncPaths struct {
	Auth, StandaloneAuth, Settings, Config, HostADC string
}

// Resolvers keep native paths, host environment, OS keyring, and optional CLI
// inspection independent of the process HOME, especially in tests.
type AccountSync struct {
	mu                      sync.Mutex
	dir                     string
	resolve                 func(HarnessConfig) (accountSyncPaths, error)
	getenv                  func(string) string
	keyring                 accountKeyring
	inspectCodexQuota       func(context.Context, HarnessConfig, string) (InspectionResult, error)
	inspectCodex            func(context.Context, HarnessConfig, string) (InspectionResult, error)
	inspectAntigravity      func(context.Context, HarnessConfig, accountSyncPaths, string, string) (antigravityQuotaResult, error)
	antigravityQuotaBaseURL string
	antigravityQuotaHTTP    *http.Client
	now                     func() time.Time
}

func NewAccountSync(statePath string) (*AccountSync, error) {
	if !filepath.IsAbs(statePath) {
		return nil, errors.New("account sync requires an absolute private state path")
	}
	s := &AccountSync{dir: statePath + ".account-sync", getenv: os.Getenv, keyring: defaultAccountKeyring(), inspectCodex: inspectCodexAccount, now: time.Now}
	s.inspectAntigravity = s.inspectAntigravityQuota
	s.inspectCodexQuota = func(ctx context.Context, p HarnessConfig, cwd string) (InspectionResult, error) {
		return inspectCodexAccountMode(ctx, p, cwd, true)
	}
	if err := syncCheckPath(s.dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return nil, errors.New("cannot create private account sync directory")
	}
	if err := os.Chmod(s.dir, 0700); err != nil {
		return nil, errors.New("cannot restrict account sync directory permissions")
	}
	s.resolve = s.nativePaths
	return s, nil
}

func accountRead(path string, private bool, limit int64) ([]byte, bool, error) {
	if err := syncCheckPath(path); err != nil {
		return nil, false, err
	}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil, false, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, false, errors.New("account file must be a bounded regular file")
	}
	if private {
		if err := checkPrivateFile(path, info); err != nil {
			return nil, false, errors.New("account sync file permissions must be owner-only")
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false, errors.New("cannot read account file")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, false, errors.New("account file exceeds read limit")
	}
	return raw, true, nil
}

func accountReadObject(path string) (map[string]json.RawMessage, bool, error) {
	raw, exists, err := accountRead(path, false, accountPayloadMaxBytes)
	if err != nil || !exists {
		return map[string]json.RawMessage{}, exists, err
	}
	obj, err := accountJSONObject(raw)
	return obj, exists, err
}

func (s *AccountSync) envPath(harnessID string) string {
	return filepath.Join(s.dir, "managed-env", harnessID+".json")
}

func (s *AccountSync) adcPath(harnessID string) string {
	return filepath.Join(s.dir, "managed-files", harnessID, "adc.json")
}

// A native file may represent the same account differently from its cloud
// envelope (API-key shorthand, or a provider bundle merged with other accounts).
// Keep only hashes and the selected provider IDs so inspection can compare the
// account that was actually synced without retaining another copy of secrets.
type accountPayloadState struct {
	PayloadHash string   `json:"payloadHash"`
	NativeHash  string   `json:"nativeHash"`
	Providers   []string `json:"providers,omitempty"`
}

func (s *AccountSync) payloadStatePath(harnessID string) string {
	return filepath.Join(s.dir, "managed-files", harnessID, "payload-state.json")
}

func (s *AccountSync) recordPayloadState(profile HarnessConfig, payload AccountPayloadEnvelope, selected []string) error {
	if !safeID.MatchString(profile.ID) {
		return errors.New("invalid account sync Harness identity")
	}
	metadata := accountPayloadState{}
	native := payload
	if len(payload.Providers) > 0 {
		native.Providers = map[string]json.RawMessage{}
		for id, raw := range payload.Providers {
			command, environment := accountReferences(raw)
			if accountSelected(id, selected) && !command && !environment {
				metadata.Providers = append(metadata.Providers, id)
				native.Providers[id] = raw
			}
		}
		if len(native.Providers) == 0 {
			return nil
		}
	}
	sort.Strings(metadata.Providers)
	// Derive the expected native representation from the captured/cloud bytes,
	// never from a second read. An external CLI edit between capture and upload
	// must show up as drift, rather than being associated with the old payload.
	switch payload.Format {
	case "codex_api_key_v1":
		native.Format, native.Token = "codex_auth_json_v1", ""
		native.RawJSON, _ = json.Marshal(map[string]string{"OPENAI_API_KEY": payload.Token})
	case "qwen_oauth_v1":
		selectedType := payload.ConfigFields["selectedType"]
		if selectedType == "" {
			selectedType = "qwen-oauth"
		}
		native.ConfigFields = map[string]string{"selectedType": selectedType}
	case "qwen_api_key_v1":
		native.ConfigFields = nil
	case "antigravity_oauth_token_v1":
		native.Token = antigravityStableTokenIdentity(payload.Token)
	}
	var err error
	metadata.NativeHash, err = native.PayloadHash()
	if err != nil {
		return err
	}
	metadata.PayloadHash, err = payload.PayloadHash()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	return syncAtomic(s.payloadStatePath(profile.ID), raw)
}

func (s *AccountSync) RecordCapturedPayload(profile HarnessConfig, payload AccountPayloadEnvelope) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recordPayloadState(profile, payload, nil)
}

func (s *AccountSync) observedPayloadHash(profile HarnessConfig, payload AccountPayloadEnvelope) (string, error) {
	fallback, err := payload.PayloadHash()
	if err != nil {
		return "", err
	}
	raw, exists, err := accountRead(s.payloadStatePath(profile.ID), true, 32<<10)
	if err != nil || !exists {
		return fallback, err
	}
	var metadata accountPayloadState
	if json.Unmarshal(raw, &metadata) != nil || !syncValidHash(metadata.PayloadHash) || !syncValidHash(metadata.NativeHash) {
		return "", errors.New("invalid private account payload state")
	}
	if len(metadata.Providers) > 0 {
		providers := map[string]json.RawMessage{}
		for _, id := range metadata.Providers {
			if raw, exists := payload.Providers[id]; exists {
				providers[id] = raw
			}
		}
		payload.Providers = providers
	}
	if payload.Format == "antigravity_oauth_token_v1" {
		payload.Token = antigravityStableTokenIdentity(payload.Token)
	}
	hash, err := payload.PayloadHash()
	if err == nil && hash == metadata.NativeHash {
		return metadata.PayloadHash, nil
	}
	return hash, err
}

func (s *AccountSync) ManagedEnv(harnessID string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.managedEnv(harnessID)
}

func (s *AccountSync) managedEnv(harnessID string) (map[string]string, error) {
	if !safeID.MatchString(harnessID) {
		return nil, errors.New("invalid account sync Harness identity")
	}
	raw, exists, err := accountRead(s.envPath(harnessID), true, accountPayloadMaxBytes)
	if err != nil {
		return nil, err
	}
	env := map[string]string{}
	if exists && (json.Unmarshal(raw, &env) != nil || env == nil) {
		return nil, errors.New("invalid private managed environment")
	}
	for key, value := range env {
		if !accountManagedEnvKey(key) || value == "" || strings.ContainsRune(value, 0) {
			return nil, errors.New("invalid managed account environment variable")
		}
	}
	return env, nil
}

func accountManagedEnvKey(key string) bool {
	switch key {
	case "ANTHROPIC_API_KEY", "OPENAI_API_KEY", "DASHSCOPE_API_KEY", "COPILOT_GITHUB_TOKEN", "AGY_ADC_AUTH", "GOOGLE_APPLICATION_CREDENTIALS":
		return true
	}
	return false
}

type accountFileSnapshot struct {
	Path   string `json:"path"`
	Absent bool   `json:"absent"`
	Bytes  []byte `json:"bytes,omitempty"`
}

type accountBackup struct {
	Version   int                      `json:"version"`
	HarnessID string                   `json:"harnessId"`
	Vendor    string                   `json:"vendor"`
	CreatedAt time.Time                `json:"createdAt"`
	Files     []accountFileSnapshot    `json:"files"`
	Keyring   []accountKeyringSnapshot `json:"keyring,omitempty"`
}

// nil bytes mean absent; an empty non-nil slice is an existing empty file.
type accountChanges map[string][]byte

func (s *AccountSync) backup(profile HarnessConfig, changes accountChanges, keyringChanges accountKeyringChanges) (string, accountBackup, error) {
	b := accountBackup{Version: 1, HarnessID: profile.ID, Vendor: accountVendor(profile), CreatedAt: s.now().UTC()}
	paths := make([]string, 0, len(changes))
	for path := range changes {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		raw, exists, err := accountRead(path, false, 1<<20)
		if err != nil {
			return "", b, err
		}
		b.Files = append(b.Files, accountFileSnapshot{Path: path, Absent: !exists, Bytes: raw})
	}
	if len(keyringChanges) > 0 && s.keyring != nil && s.keyring.Available() {
		targets := make([]accountKeyringTarget, 0, len(keyringChanges))
		for target := range keyringChanges {
			targets = append(targets, target)
		}
		sort.Slice(targets, func(i, j int) bool {
			if targets[i].Service != targets[j].Service {
				return targets[i].Service < targets[j].Service
			}
			return targets[i].User < targets[j].User
		})
		for _, target := range targets {
			secret, exists, err := s.keyring.Get(target.Service, target.User)
			if err != nil {
				return "", b, err
			}
			b.Keyring = append(b.Keyring, accountKeyringSnapshot{Service: target.Service, User: target.User, Absent: !exists, Secret: secret})
		}
	}
	if err := s.pruneBackups(); err != nil {
		return "", b, err
	}
	id := "acctbak_" + randomID()
	raw, err := json.Marshal(b)
	if err == nil {
		err = syncAtomic(filepath.Join(s.dir, "backups", id+".json"), raw)
	}
	return id, b, err
}

func (s *AccountSync) pruneBackups() error {
	dir := filepath.Join(s.dir, "backups")
	if err := syncCheckPath(dir); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return errors.New("cannot inspect account backups")
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "acctbak_") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if err := syncCheckPath(path); err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return errors.New("cannot inspect account backup age")
		}
		if info.Mode().IsRegular() && s.now().Sub(info.ModTime()) > 7*24*time.Hour {
			if err := os.Remove(path); err != nil {
				return errors.New("cannot prune expired account backup")
			}
		}
	}
	return nil
}

func accountReplace(path string, raw []byte) error {
	if raw != nil {
		return syncAtomic(path, raw)
	}
	if err := syncCheckPath(path); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.New("cannot remove account file")
	}
	return syncDirectory(filepath.Dir(path))
}

func (s *AccountSync) restoreAccountBackup(b accountBackup) error {
	var errs error
	for _, file := range b.Files {
		raw := file.Bytes
		if file.Absent {
			raw = nil
		} else if raw == nil {
			raw = []byte{}
		}
		errs = errors.Join(errs, accountReplace(file.Path, raw))
	}
	for _, entry := range b.Keyring {
		if s.keyring == nil || !s.keyring.Available() {
			errs = errors.Join(errs, errors.New("OS keyring is unavailable for backup restoration"))
			continue
		}
		if entry.Absent {
			errs = errors.Join(errs, s.keyring.Delete(entry.Service, entry.User))
		} else {
			errs = errors.Join(errs, s.keyring.Set(entry.Service, entry.User, entry.Secret))
		}
	}
	return errs
}

func (s *AccountSync) mutate(ctx context.Context, profile HarnessConfig, action, mode string, changes accountChanges, keyringChanges accountKeyringChanges, warnings []string, cwd string, payload *AccountPayloadEnvelope, selected []string) (AccountSyncResult, error) {
	result := AccountSyncResult{Action: action, Vendor: accountVendor(profile), Supported: true, PushMode: mode, Warnings: warnings}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	changes[s.payloadStatePath(profile.ID)] = nil
	id, backup, err := s.backup(profile, changes, keyringChanges)
	if err != nil {
		return result, err
	}
	result.BackupID = id
	// Preflight every target before touching any native file or keyring entry.
	// If a later write or verification fails, restore all snapshots, retaining the recovery handle.
	for _, file := range backup.Files {
		if err = ctx.Err(); err == nil {
			err = accountReplace(file.Path, changes[file.Path])
		}
		if err != nil {
			return result, errors.Join(err, s.restoreAccountBackup(backup))
		}
	}
	for _, entry := range backup.Keyring {
		target := accountKeyringTarget{Service: entry.Service, User: entry.User}
		desired := keyringChanges[target]
		if err = ctx.Err(); err == nil {
			if desired == nil {
				err = s.keyring.Delete(target.Service, target.User)
			} else {
				err = s.keyring.Set(target.Service, target.User, *desired)
			}
		}
		if err != nil {
			return result, errors.Join(err, s.restoreAccountBackup(backup))
		}
	}
	if payload != nil {
		if err := s.recordPayloadState(profile, *payload, selected); err != nil {
			return result, errors.Join(err, s.restoreAccountBackup(backup))
		}
	}
	state, err := s.inspectAccount(ctx, profile, cwd, action != "push")
	if err == nil && payload != nil {
		var expected string
		expected, err = payload.PayloadHash()
		if err == nil && state.LocalPayloadHash != expected {
			err = errors.New("Applied account credentials did not match the requested payload hash.")
		}
	}
	if err != nil {
		return result, errors.Join(err, s.restoreAccountBackup(backup))
	}
	result.State, result.PathLabel = &state, state.PathLabel
	for _, warning := range state.Warnings {
		result.Warnings = appendOnce(result.Warnings, warning)
	}
	result.Applied, result.Cleared = action == "push", action == "clear"
	result.Summary = "Local account updated; start a new Harness process to load the credentials."
	return result, nil
}

func (s *AccountSync) Rollback(ctx context.Context, profile HarnessConfig, backupID, cwd string) (AccountSyncResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := AccountSyncResult{Action: "rollback", Vendor: accountVendor(profile), Supported: true, BackupID: backupID}
	if !safeID.MatchString(profile.ID) {
		return result, errors.New("invalid account sync Harness identity")
	}
	if !strings.HasPrefix(backupID, "acctbak_") || !syncOpaqueID.MatchString(backupID) {
		return result, errors.New("invalid account backup identity")
	}
	raw, exists, err := accountRead(filepath.Join(s.dir, "backups", backupID+".json"), true, 8<<20)
	if err != nil {
		return result, err
	}
	var backup accountBackup
	if !exists || json.Unmarshal(raw, &backup) != nil || backup.Version != 1 || backup.HarnessID != profile.ID || backup.Vendor != accountVendor(profile) || (len(backup.Files) == 0 && len(backup.Keyring) == 0) || s.now().Sub(backup.CreatedAt) > 7*24*time.Hour {
		return result, errors.New("account backup is missing, expired, or belongs to another Harness")
	}
	paths, err := s.resolve(profile)
	if err != nil {
		return result, err
	}
	allowed := map[string]bool{s.envPath(profile.ID): true, s.adcPath(profile.ID): true, s.payloadStatePath(profile.ID): true, paths.Auth: true, paths.StandaloneAuth: true, paths.Settings: true}
	for _, file := range backup.Files {
		if file.Path == "" || !allowed[file.Path] {
			return result, errors.New("account backup target does not match this Harness")
		}
		if err := syncCheckPath(file.Path); err != nil {
			return result, err
		}
	}
	for _, entry := range backup.Keyring {
		if accountVendor(profile) != "antigravity" || entry.Service != antigravityKeyringService || entry.User != antigravityKeyringUser {
			return result, errors.New("account backup keyring target does not match this Harness")
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := s.restoreAccountBackup(backup); err != nil {
		return result, err
	}
	state, err := s.inspect(ctx, profile, cwd)
	if err != nil {
		return result, err
	}
	result.RolledBack, result.State, result.PathLabel = true, &state, state.PathLabel
	result.Summary = "Previous local account files and managed environment restored."
	return result, nil
}
