package platform

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

const codexKeyringGuidance = `Codex 当前使用系统钥匙串保存凭据，请在 ~/.codex/config.toml 设置 cli_auth_credentials_store = "file" 后重新登录，或直接配置 API Key。`
const antigravityKeyringGuidance = "桌面端 Antigravity 默认使用系统钥匙串，跨机/集群同步建议使用 GCP ADC 凭证或无头 Token 文件。"
const copilotKeyringGuidance = "Copilot 桌面端凭据保存在系统钥匙串或宿主机环境变量中，无法直接拉取；建议在云端添加 Fine-grained GitHub PAT 后下发。"

func stripJSONComments(raw []byte) []byte {
	text := strings.TrimPrefix(string(raw), "\ufeff")
	out := make([]byte, 0, len(text))
	inString := false
	escaped := false
	for i := 0; i < len(text); i++ {
		c := text[i]
		if inString {
			out = append(out, c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			out = append(out, c)
			continue
		}
		if c == '/' && i+1 < len(text) && text[i+1] == '/' {
			for i += 2; i < len(text) && text[i] != '\n'; i++ {
			}
			if i < len(text) && text[i] == '\n' {
				out = append(out, '\n')
			}
			continue
		}
		if c == '/' && i+1 < len(text) && text[i+1] == '*' {
			for i += 2; i+1 < len(text) && !(text[i] == '*' && text[i+1] == '/'); i++ {
			}
			i++
			continue
		}
		out = append(out, c)
	}
	return out
}

func copilotReadConfig(path string) (map[string]json.RawMessage, bool, bool, error) {
	raw, exists, err := accountRead(path, false, accountPayloadMaxBytes)
	if err != nil || !exists {
		return map[string]json.RawMessage{}, exists, true, err
	}
	if obj, err := accountJSONObject(raw); err == nil {
		return obj, true, true, nil
	}
	if obj, err := accountJSONObject(stripJSONComments(raw)); err == nil {
		return obj, true, false, nil
	}
	return nil, true, false, nil
}

func accountVendor(profile HarnessConfig) string {
	switch profile.Protocol {
	case "codex-app-server":
		return "codex"
	case "pi-rpc":
		return "pi"
	}
	base := strings.ToLower(filepath.Base(strings.ReplaceAll(profile.Command, `\`, "/")))
	for _, suffix := range []string{".exe", ".cmd", ".bat"} {
		base = strings.TrimSuffix(base, suffix)
	}
	switch base {
	case "agy":
		return "antigravity"
	case "claude-agent-acp", "claude":
		return "claude"
	case "codex", "pi", "opencode", "copilot", "qwen":
		return base
	}
	switch strings.ToLower(profile.ID) {
	case "codex", "pi", "antigravity", "claude", "opencode", "copilot", "qwen":
		return strings.ToLower(profile.ID)
	}
	name := strings.ToLower(strings.TrimSpace(profile.Name))
	switch {
	case strings.Contains(name, "codex"):
		return "codex"
	case strings.Contains(name, "antigravity"):
		return "antigravity"
	case strings.Contains(name, "claude"):
		return "claude"
	case strings.Contains(name, "opencode"):
		return "opencode"
	case strings.Contains(name, "copilot"):
		return "copilot"
	case strings.Contains(name, "qwen"):
		return "qwen"
	case name == "pi" || strings.HasPrefix(name, "pi "):
		return "pi"
	}
	return ""
}

func (s *AccountSync) nativePaths(profile HarnessConfig) (accountSyncPaths, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return accountSyncPaths{}, errors.New("cannot resolve native account home")
	}
	dir := func(key string, defaults ...string) string {
		if value := s.getenv(key); value != "" {
			return syncExpandHome(value, home)
		}
		return filepath.Join(append([]string{home}, defaults...)...)
	}
	var paths accountSyncPaths
	switch accountVendor(profile) {
	case "codex":
		root := dir("CODEX_HOME", ".codex")
		paths.Auth, paths.Config = filepath.Join(root, "auth.json"), filepath.Join(root, "config.toml")
	case "pi":
		piRoot := dir("PI_CODING_AGENT_DIR", ".pi", "agent")
		paths.Auth = filepath.Join(piRoot, "auth.json")
		paths.Settings = filepath.Join(piRoot, "settings.json")
		paths.Config = filepath.Join(piRoot, "models.json")
	case "opencode":
		paths.Auth = filepath.Join(dir("XDG_DATA_HOME", ".local", "share"), "opencode", "auth.json")
		if runtime.GOOS == "windows" && s.getenv("XDG_DATA_HOME") == "" {
			_, exists, err := accountRead(paths.Auth, false, accountPayloadMaxBytes)
			if err != nil {
				return paths, err
			}
			if !exists && s.getenv("LOCALAPPDATA") != "" {
				other := filepath.Join(s.getenv("LOCALAPPDATA"), "opencode", "auth.json")
				_, exists, err = accountRead(other, false, accountPayloadMaxBytes)
				if err != nil {
					return paths, err
				}
				if exists {
					paths.Auth = other
				}
			}
		}
	case "claude":
		paths.Auth = filepath.Join(dir("CLAUDE_CONFIG_DIR", ".claude"), ".credentials.json")
	case "qwen":
		paths.Auth, paths.Settings = filepath.Join(home, ".qwen", "oauth_creds.json"), filepath.Join(home, ".qwen", "settings.json")
	case "copilot":
		paths.Auth = filepath.Join(dir("COPILOT_HOME", ".copilot"), "config.json")
	case "antigravity":
		paths.Auth = filepath.Join(home, ".gemini", "antigravity-cli", "antigravity-oauth-token")
		paths.StandaloneAuth = filepath.Join(home, ".gemini", "jetski-standalone-oauth-token")
		paths.HostADC = dir("GOOGLE_APPLICATION_CREDENTIALS", ".config", "gcloud", "application_default_credentials.json")
	}
	return paths, nil
}

func accountPathLabel(vendor string) string {
	return map[string]string{
		"codex": "$CODEX_HOME/auth.json", "pi": "$PI_CODING_AGENT_DIR/auth.json",
		"opencode": "$XDG_DATA_HOME/opencode/auth.json", "claude": "$CLAUDE_CONFIG_DIR/.credentials.json",
		"qwen": "~/.qwen/oauth_creds.json", "copilot": "$COPILOT_HOME/config.json",
		"antigravity": "~/.gemini/antigravity-cli/antigravity-oauth-token",
	}[vendor]
}

func accountCapabilities(vendor string) AccountSyncCapabilities {
	caps := AccountSyncCapabilities{Vendor: vendor, CanInspect: vendor != "", CanPush: vendor != "", Strategy: "none", PushModes: []string{}}
	switch vendor {
	case "codex":
		caps.Strategy, caps.PushModes, caps.CanInspectQuota = "file_replace", []string{"native_file"}, true
	case "pi", "opencode":
		caps.Strategy, caps.PushModes = "json_provider_merge", []string{"native_file"}
	case "claude":
		caps.Strategy, caps.PushModes = "env_or_file", []string{"native_file", "managed_env"}
	case "qwen":
		caps.Strategy, caps.PushModes = "file_plus_config", []string{"native_file", "managed_env"}
	case "copilot":
		caps.Strategy, caps.PushModes = "env_or_file", []string{"managed_env"}
	case "antigravity":
		caps.Strategy, caps.PushModes, caps.CanInspectQuota = "adc_or_file", []string{"native_file", "managed_env"}, true
	default:
		caps.PushBlockedReason = "This custom Harness has no account sync driver."
	}
	return caps
}

func accountString(obj map[string]json.RawMessage, key string) string {
	var value string
	_ = json.Unmarshal(obj[key], &value)
	return value
}

// Provider references are detected recursively without interpreting or executing
// them. Unknown upstream fields remain intact in capture and merge operations.
func accountReferences(raw json.RawMessage) (command, environment bool) {
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return false, false
	}
	var walk func(any)
	walk = func(v any) {
		switch v := v.(type) {
		case string:
			command = command || strings.HasPrefix(strings.TrimSpace(v), "!")
			environment = environment || strings.HasPrefix(strings.TrimSpace(v), "$")
		case map[string]any:
			for _, item := range v {
				walk(item)
			}
		case []any:
			for _, item := range v {
				walk(item)
			}
		}
	}
	walk(value)
	return
}

func providerAuthKind(raw json.RawMessage) string {
	var value map[string]json.RawMessage
	_ = json.Unmarshal(raw, &value)
	if accountString(value, "type") == "oauth" {
		return "oauth_session"
	}
	return "api_key"
}

func accountSelected(id string, selected []string) bool {
	if len(selected) == 0 {
		return true
	}
	for _, key := range selected {
		if key == id {
			return true
		}
	}
	return false
}

func (s *AccountSync) codexKeyring(paths accountSyncPaths) (bool, error) {
	raw, exists, err := accountRead(paths.Config, false, 1<<20)
	if err != nil || !exists {
		return false, err
	}
	var config struct {
		Store string `toml:"cli_auth_credentials_store"`
	}
	if toml.Unmarshal(raw, &config) != nil {
		return false, errors.New("cannot parse Codex credential storage configuration")
	}
	return config.Store == "keyring", nil
}

func (s *AccountSync) Inspect(ctx context.Context, profile HarnessConfig, cwd string) (MachineAccountState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inspect(ctx, profile, cwd)
}

func (s *AccountSync) inspect(ctx context.Context, profile HarnessConfig, cwd string) (MachineAccountState, error) {
	return s.inspectAccount(ctx, profile, cwd, true)
}

func (s *AccountSync) inspectAccount(ctx context.Context, profile HarnessConfig, cwd string, remoteQuota bool) (MachineAccountState, error) {
	vendor := accountVendor(profile)
	state := MachineAccountState{Vendor: vendor, Status: "signed_out", AuthKind: "metadata_only", StorageMode: "none", PathLabel: accountPathLabel(vendor), QuotaStatus: "not_applicable", Quotas: []NativeAccountQuota{}, Capabilities: accountCapabilities(vendor), CheckedAt: s.now().UTC().Format(time.RFC3339Nano)}
	if vendor == "" {
		state.Status = "unavailable"
		return state, nil
	}
	paths, err := s.resolve(profile)
	if err != nil {
		return state, err
	}
	env, err := s.managedEnv(profile.ID)
	if err != nil {
		return state, err
	}
	payload, mode, err := s.capture(profile, paths, env, nil)
	if err != nil && !errors.Is(err, errAccountNotPortable) {
		return state, err
	}
	if err == nil {
		state.LocalPayloadHash, err = s.observedPayloadHash(profile, payload)
		if err != nil {
			return state, err
		}
		state.Status, state.AuthKind, state.StorageMode, state.Capabilities.CanPull = "authenticated", payload.AuthKind, mode, true
	}
	switch vendor {
	case "codex":
		if payload.Format == "codex_auth_json_v1" {
			state.AuthType = "apiKey"
			if payload.AuthKind == "oauth_session" {
				state.AuthType = "chatgpt"
				obj, _ := accountJSONObject(payload.RawJSON)
				tokens, _ := accountJSONObject(obj["tokens"])
				state.AccountID = shortText(accountString(tokens, "account_id"), 128)
			}
		}
		keyring, err := s.codexKeyring(paths)
		if err != nil {
			return state, err
		}
		state.QuotaStatus = "unavailable"
		if keyring {
			state.Warnings = append(state.Warnings, codexKeyringGuidance)
			if !state.Capabilities.CanPull {
				state.StorageMode, state.Capabilities.PullBlockedReason = "keyring", codexKeyringGuidance
			}
		}
		if remoteQuota && s.inspectCodex != nil && cwd != "" {
			if info, err := os.Stat(cwd); err == nil && info.IsDir() {
				if executable, err := resolveExecutable(profile.Command, true); err == nil {
					profile.Command = executable
					result, err := s.inspectCodex(ctx, profile, cwd)
					if err == nil {
						state.Warnings = append(state.Warnings, result.Warnings...)
					}
					if err == nil && result.Account != nil && result.Account.Status != "unavailable" {
						account := result.Account
						state.Status, state.Email, state.Plan, state.AuthType = account.Status, account.Email, account.Plan, account.AuthType
						state.QuotaStatus, state.Quotas = account.QuotaStatus, account.Quotas
						if state.Quotas == nil {
							state.Quotas = []NativeAccountQuota{}
						}
						if account.Status == "authenticated" && !state.Capabilities.CanPull {
							state.StorageMode, state.Capabilities.PullBlockedReason = "keyring", codexKeyringGuidance
						}
					}
				}
			}
		}
	case "pi", "opencode":
		obj, _, err := accountReadObject(paths.Auth)
		if err != nil {
			return state, err
		}
		keys := make([]string, 0, len(obj))
		for key := range obj {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			command, environment := accountReferences(obj[key])
			provider := AccountProvider{ID: key, AuthKind: providerAuthKind(obj[key]), Portable: !command && !environment}
			if !provider.Portable {
				provider.Note = "References a local environment variable or executable command."
			}
			state.Providers = append(state.Providers, provider)
		}
		if len(keys) > 0 {
			state.Status, state.StorageMode, state.AuthKind = "authenticated", "file", "provider_bundle"
		}
	case "claude":
		if s.getenv("ANTHROPIC_API_KEY") != "" {
			state.EnvOverrides = []string{"ANTHROPIC_API_KEY"}
			state.Warnings = append(state.Warnings, "Host ANTHROPIC_API_KEY overrides native OAuth credentials.")
			if env["ANTHROPIC_API_KEY"] == "" {
				state.Status, state.StorageMode = "authenticated", "env"
				if payload.Format == "" {
					state.AuthKind = "api_key"
				}
			}
		}
		if payload.Format == "claude_credentials_v1" {
			obj, _ := accountJSONObject(payload.RawJSON)
			oauth, _ := accountJSONObject(obj["claudeAiOauth"])
			state.Plan = shortText(accountString(oauth, "subscriptionType"), 128)
		}
	case "qwen":
		if payload.Format == "qwen_oauth_v1" {
			state.AuthType = payload.ConfigFields["selectedType"]
			obj, _ := accountJSONObject(payload.RawJSON)
			var expiry int64
			_ = json.Unmarshal(obj["expiry_date"], &expiry)
			if expiry > 0 && expiry < s.now().UnixMilli() {
				state.Warnings = append(state.Warnings, "Qwen OAuth access token is expired; the native CLI may need to refresh it.")
			}
		}
	case "copilot":
		if !state.Capabilities.CanPull {
			_, exists, _, err := copilotReadConfig(paths.Auth)
			if err != nil {
				return state, err
			}
			if runtime.GOOS == "darwin" || runtime.GOOS == "windows" {
				state.StorageMode = "keyring"
			} else if exists {
				state.StorageMode = "file"
			}
		}
		for _, key := range []string{"COPILOT_GITHUB_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"} {
			if s.getenv(key) != "" {
				state.EnvOverrides = append(state.EnvOverrides, key)
			}
		}
		if len(state.EnvOverrides) > 0 {
			state.Status, state.StorageMode, state.AuthKind = "authenticated", "env", "api_key"
			state.Warnings = append(state.Warnings, "Host GitHub token variables take precedence over stored Copilot credentials.")
		}
		if !state.Capabilities.CanPull {
			state.Capabilities.PullBlockedReason = copilotKeyringGuidance
		}
	case "antigravity":
		if mode == "managed_env" || payload.Format == "antigravity_adc_v1" {
			state.PathLabel = "GCP ADC credentials"
		} else if mode == "keyring" {
			state.PathLabel = "系统钥匙串 (gemini:antigravity)"
		}
		if payload.Format == "antigravity_oauth_token_v1" {
			email, authMethod, expiry := antigravityTokenMeta(payload.Token)
			state.Email = email
			if authMethod != "" {
				state.AuthType = authMethod
			} else {
				state.AuthType = "oauth"
			}
			state.QuotaStatus = "unavailable"
			if remoteQuota && s.inspectAntigravity != nil {
				quotaRes, qErr := s.inspectAntigravity(ctx, profile, paths, mode, payload.Token)
				if qErr == nil {
					if quotaRes.Plan != "" {
						state.Plan = quotaRes.Plan
					}
					if len(quotaRes.Quotas) > 0 {
						state.QuotaStatus = "available"
						state.Quotas = quotaRes.Quotas
					}
					state.Warnings = append(state.Warnings, quotaRes.Warnings...)
				} else {
					state.Warnings = append(state.Warnings, "未能读取 Antigravity 实时额度："+qErr.Error())
				}
			}
			if state.QuotaStatus != "available" && expiry != "" {
				if parsed, err := time.Parse(time.RFC3339Nano, expiry); err == nil && parsed.Before(s.now()) {
					state.Warnings = append(state.Warnings, "Antigravity OAuth access token 已过期，下次运行 agy 时将自动使用 refresh_token 刷新。")
				}
			}
		}
		if !state.Capabilities.CanPull {
			state.Capabilities.PullBlockedReason = "本机未检测到 Antigravity 登录凭据（系统钥匙串 gemini:antigravity、Token 文件或 GCP ADC），请先登录 agy 后刷新探测，或直接从云端下发。"
		}
	}
	if !state.Capabilities.CanPull && state.Capabilities.PullBlockedReason == "" {
		state.Capabilities.PullBlockedReason = "No portable local credentials are available."
	}
	return state, nil
}

var errAccountNotPortable = errors.New("no portable local account credentials are available")

func (s *AccountSync) Capture(ctx context.Context, profile HarnessConfig, selected []string) (AccountPayloadEnvelope, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return AccountPayloadEnvelope{}, err
	}
	paths, err := s.resolve(profile)
	if err != nil {
		return AccountPayloadEnvelope{}, err
	}
	env, err := s.managedEnv(profile.ID)
	if err != nil {
		return AccountPayloadEnvelope{}, err
	}
	payload, _, err := s.capture(profile, paths, env, selected)
	if err == nil {
		_, err = canonicalAccountPayload(payload)
	}
	return payload, err
}

func (s *AccountSync) capture(profile HarnessConfig, paths accountSyncPaths, env map[string]string, selected []string) (AccountPayloadEnvelope, string, error) {
	vendor := accountVendor(profile)
	p := AccountPayloadEnvelope{Version: 1, Vendor: vendor}
	mode := "file"
	object := func(path, format, kind string) error {
		obj, exists, err := accountReadObject(path)
		if err != nil {
			return err
		}
		if !exists || len(obj) == 0 {
			return errAccountNotPortable
		}
		p.RawJSON, err = json.Marshal(obj)
		p.Format, p.AuthKind = format, kind
		return err
	}
	key := func(name, format string) error {
		if env[name] == "" {
			return errAccountNotPortable
		}
		p.Format, p.AuthKind, p.Token, mode = format, "api_key", env[name], "managed_env"
		return nil
	}
	var err error
	switch vendor {
	case "codex":
		err = object(paths.Auth, "codex_auth_json_v1", "api_key")
		if err == nil {
			obj, _ := accountJSONObject(p.RawJSON)
			if len(obj["tokens"]) > 0 && string(obj["tokens"]) != "null" || accountString(obj, "auth_mode") == "chatgpt" {
				p.AuthKind = "oauth_session"
			}
		}
	case "pi", "opencode":
		var obj map[string]json.RawMessage
		obj, _, err = accountReadObject(paths.Auth)
		if err != nil {
			break
		}
		p.Providers = map[string]json.RawMessage{}
		for id, raw := range obj {
			command, environment := accountReferences(raw)
			if accountSelected(id, selected) && !command && !environment {
				p.Providers[id] = raw
			}
		}
		p.Format, p.AuthKind = vendor+"_auth_providers_v1", "provider_bundle"
		if len(p.Providers) == 0 {
			err = errAccountNotPortable
			break
		}
		if vendor == "pi" {
			fields := map[string]string{}
			if settings, exists, sErr := accountReadObject(paths.Settings); sErr == nil && exists {
				if dp := accountString(settings, "defaultProvider"); dp != "" && validConfigIdentity(dp) {
					fields["defaultProvider"] = dp
				}
				if dm := accountString(settings, "defaultModel"); dm != "" && len(dm) <= 256 && !strings.ContainsAny(dm, "\r\n\x00") {
					fields["defaultModel"] = dm
				}
			}
			if rawModels, exists, mErr := accountRead(paths.Config, false, 65536); mErr == nil && exists && len(rawModels) > 0 {
				if normModels, nErr := normalizedAccountJSON(rawModels); nErr == nil {
					if cmd, _ := accountReferences(normModels); !cmd {
						if _, oErr := accountJSONObject(normModels); oErr == nil {
							fields["modelsJson"] = string(normModels)
						}
					}
				}
			}
			if len(fields) > 0 {
				p.ConfigFields = fields
			}
		}
	case "claude":
		if env["ANTHROPIC_API_KEY"] != "" {
			err = key("ANTHROPIC_API_KEY", "claude_api_key_v1")
		} else {
			err = object(paths.Auth, "claude_credentials_v1", "oauth_session")
		}
	case "qwen":
		if env["DASHSCOPE_API_KEY"] != "" || env["OPENAI_API_KEY"] != "" {
			name := "DASHSCOPE_API_KEY"
			if env[name] == "" {
				name = "OPENAI_API_KEY"
			}
			err = key(name, "qwen_api_key_v1")
		} else {
			err = object(paths.Auth, "qwen_oauth_v1", "oauth_session")
			if err == nil {
				var settings map[string]json.RawMessage
				settings, _, err = accountReadObject(paths.Settings)
				security, _ := accountJSONObject(settings["security"])
				auth, _ := accountJSONObject(security["auth"])
				if value := accountString(auth, "selectedType"); value != "" {
					p.ConfigFields = map[string]string{"selectedType": value}
				}
			}
		}
	case "copilot":
		err = key("COPILOT_GITHUB_TOKEN", "copilot_token_v1")
		if err != nil {
			var obj map[string]json.RawMessage
			obj, _, _, err = copilotReadConfig(paths.Auth)
			if err != nil {
				break
			}
			for _, name := range []string{"github_token", "githubToken", "oauth_token", "token"} {
				if value := accountString(obj, name); value != "" {
					p.Token, p.Format, p.AuthKind = value, "copilot_token_v1", "api_key"
					break
				}
			}
			if p.Token == "" {
				err = errAccountNotPortable
			}
		}
	case "antigravity":
		adc := paths.HostADC
		if env["AGY_ADC_AUTH"] == "true" && env["GOOGLE_APPLICATION_CREDENTIALS"] != "" {
			adc, mode = env["GOOGLE_APPLICATION_CREDENTIALS"], "managed_env"
		}
		err = object(adc, "antigravity_adc_v1", "service_credentials")
		if errors.Is(err, errAccountNotPortable) && s.keyring != nil && s.keyring.Available() {
			secret, exists, kerr := s.keyring.Get(antigravityKeyringService, antigravityKeyringUser)
			if kerr != nil {
				err = kerr
			} else if exists {
				if normalized := normalizeAntigravityOAuthToken(secret); normalized != "" {
					p.Token, p.Format, p.AuthKind, mode, err = normalized, "antigravity_oauth_token_v1", "oauth_session", "keyring", nil
				}
			}
		}
		if errors.Is(err, errAccountNotPortable) {
			for _, candidate := range []string{paths.Auth, paths.StandaloneAuth} {
				if candidate == "" {
					continue
				}
				raw, exists, rerr := accountRead(candidate, false, accountPayloadMaxBytes)
				if rerr != nil {
					err = rerr
					break
				}
				if exists {
					if normalized := normalizeAntigravityOAuthToken(string(raw)); normalized != "" {
						p.Token, p.Format, p.AuthKind, mode, err = normalized, "antigravity_oauth_token_v1", "oauth_session", "file", nil
						break
					}
				}
			}
		}
	default:
		err = errAccountNotPortable
	}
	return p, mode, err
}

func validateAccountPayload(p AccountPayloadEnvelope, vendor string) error {
	if p.Version != 1 || vendor == "" || p.Vendor != vendor {
		return errors.New("account payload version or vendor does not match this Harness")
	}
	if _, err := canonicalAccountPayload(p); err != nil {
		return err
	}
	kind := ""
	switch p.Format {
	case "codex_auth_json_v1":
		if vendor == "codex" && (p.AuthKind == "api_key" || p.AuthKind == "oauth_session") {
			kind = p.AuthKind
		}
	case "codex_api_key_v1", "claude_api_key_v1", "qwen_api_key_v1", "copilot_token_v1":
		if strings.HasPrefix(p.Format, vendor+"_") {
			kind = "api_key"
		}
	case "pi_auth_providers_v1", "opencode_auth_providers_v1":
		if p.Format == vendor+"_auth_providers_v1" {
			kind = "provider_bundle"
		}
	case "claude_credentials_v1", "qwen_oauth_v1", "antigravity_oauth_token_v1":
		if strings.HasPrefix(p.Format, vendor+"_") {
			kind = "oauth_session"
		}
	case "antigravity_adc_v1":
		if vendor == "antigravity" {
			kind = "service_credentials"
		}
	}
	if kind == "" || kind != p.AuthKind {
		return errors.New("unsupported account payload format or authentication kind")
	}
	isToken := strings.HasSuffix(p.Format, "api_key_v1") || p.Format == "copilot_token_v1" || p.Format == "antigravity_oauth_token_v1"
	isProvider := kind == "provider_bundle"
	if isToken {
		invalidLines := strings.ContainsAny(p.Token, "\r\n")
		if p.Format == "antigravity_oauth_token_v1" {
			invalidLines = normalizeAntigravityOAuthToken(p.Token) == ""
		}
		if strings.TrimSpace(p.Token) == "" || strings.ContainsRune(p.Token, 0) || invalidLines || len(p.RawJSON) != 0 || len(p.Providers) != 0 {
			return errors.New("account token must be a nonempty single-line value without extra credential fields")
		}
	} else if isProvider {
		if len(p.Providers) == 0 || len(p.RawJSON) != 0 || p.Token != "" {
			return errors.New("provider bundle must contain provider entries only")
		}
		for id, raw := range p.Providers {
			if !validConfigIdentity(id) || len(id) > 128 {
				return errors.New("invalid account provider identity")
			}
			command, _ := accountReferences(raw)
			if command {
				return errors.New("executable !command account credentials cannot be synchronized")
			}
		}
	} else {
		if obj, err := accountJSONObject(p.RawJSON); err != nil || len(obj) == 0 || p.Token != "" || len(p.Providers) != 0 {
			return errors.New("account payload must contain a nonempty credential JSON object only")
		}
	}
	for name, value := range p.ConfigFields {
		if vendor == "qwen" && name == "selectedType" && validConfigIdentity(value) {
			continue
		}
		if vendor == "pi" {
			if name == "defaultProvider" && validConfigIdentity(value) {
				continue
			}
			if name == "defaultModel" && value != "" && len(value) <= 256 && !strings.ContainsAny(value, "\r\n\x00") {
				continue
			}
			if name == "modelsJson" && len(value) > 0 && len(value) <= 65536 {
				if norm, err := normalizedAccountJSON([]byte(value)); err == nil {
					if cmd, _ := accountReferences(norm); !cmd {
						if _, oErr := accountJSONObject(norm); oErr == nil {
							continue
						}
					}
				}
			}
		}
		return errors.New("unsupported account configuration field")
	}
	return nil
}

func ensurePiCustomProviderAPIKeys(raw []byte) ([]byte, error) {
	root, err := accountJSONObject(raw)
	if err != nil {
		return nil, err
	}
	if provsRaw, ok := root["providers"]; ok {
		if provs, pErr := accountJSONObject(provsRaw); pErr == nil {
			for provID, itemRaw := range provs {
				if item, iErr := accountJSONObject(itemRaw); iErr == nil {
					if accountString(item, "apiKey") == "" {
						placeholder := "AIB_PI_" + strings.Map(func(r rune) rune {
							if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
								return r
							}
							return '_'
						}, strings.ToUpper(provID)) + "_API_KEY"
						item["apiKey"], _ = json.Marshal(placeholder)
						provs[provID], _ = json.Marshal(item)
					}
				}
			}
			root["providers"], _ = json.Marshal(provs)
		}
	}
	return json.Marshal(root)
}

func mergeQwenSettings(path, selectedType string) ([]byte, error) {
	settings, _, err := accountReadObject(path)
	if err != nil {
		return nil, err
	}
	nested := func(parent map[string]json.RawMessage, key string) (map[string]json.RawMessage, error) {
		if raw, exists := parent[key]; exists {
			return accountJSONObject(raw)
		}
		return map[string]json.RawMessage{}, nil
	}
	security, err := nested(settings, "security")
	if err != nil {
		return nil, errors.New("Qwen settings security must be a JSON object")
	}
	auth, err := nested(security, "auth")
	if err != nil {
		return nil, errors.New("Qwen settings security.auth must be a JSON object")
	}
	auth["selectedType"], _ = json.Marshal(selectedType)
	security["auth"], _ = json.Marshal(auth)
	settings["security"], _ = json.Marshal(security)
	return json.Marshal(settings)
}

func (s *AccountSync) Apply(ctx context.Context, profile HarnessConfig, payload AccountPayloadEnvelope, selected []string, cwd string) (AccountSyncResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := validateAccountPayload(payload, accountVendor(profile)); err != nil {
		return AccountSyncResult{}, err
	}
	paths, err := s.resolve(profile)
	if err != nil {
		return AccountSyncResult{}, err
	}
	env, err := s.managedEnv(profile.ID)
	if err != nil {
		return AccountSyncResult{}, err
	}
	changes := accountChanges{s.envPath(profile.ID): nil}
	keyringChanges := accountKeyringChanges{}
	mode := "native_file"
	var warnings []string
	switch payload.Format {
	case "codex_auth_json_v1", "claude_credentials_v1", "qwen_oauth_v1":
		changes[paths.Auth], err = normalizedAccountJSON(payload.RawJSON)
		if payload.Format == "qwen_oauth_v1" {
			selectedType := payload.ConfigFields["selectedType"]
			if selectedType == "" {
				selectedType = "qwen-oauth"
			}
			changes[paths.Settings], err = mergeQwenSettings(paths.Settings, selectedType)
		}
	case "codex_api_key_v1":
		changes[paths.Auth], err = json.Marshal(map[string]string{"OPENAI_API_KEY": payload.Token})
	case "pi_auth_providers_v1", "opencode_auth_providers_v1":
		var providers map[string]json.RawMessage
		providers, _, err = accountReadObject(paths.Auth)
		if err != nil {
			break
		}
		count := 0
		for id, raw := range payload.Providers {
			if accountSelected(id, selected) {
				providers[id] = raw
				count++
			}
		}
		if count == 0 {
			return AccountSyncResult{}, errors.New("selected providers are absent from the cloud account")
		}
		changes[paths.Auth], err = json.Marshal(providers)
		if err == nil && payload.Format == "pi_auth_providers_v1" && len(payload.ConfigFields) > 0 {
			if dp, dm := payload.ConfigFields["defaultProvider"], payload.ConfigFields["defaultModel"]; dp != "" || dm != "" {
				settings, _, sErr := accountReadObject(paths.Settings)
				if sErr != nil {
					err = sErr
					break
				}
				if dp != "" {
					settings["defaultProvider"], _ = json.Marshal(dp)
				}
				if dm != "" {
					settings["defaultModel"], _ = json.Marshal(dm)
				}
				changes[paths.Settings], err = json.Marshal(settings)
			}
			if err == nil && payload.ConfigFields["modelsJson"] != "" && paths.Config != "" {
				changes[paths.Config], err = ensurePiCustomProviderAPIKeys([]byte(payload.ConfigFields["modelsJson"]))
			}
		}
	case "claude_api_key_v1":
		env["ANTHROPIC_API_KEY"], mode = payload.Token, "managed_env"
	case "qwen_api_key_v1":
		env["OPENAI_API_KEY"], env["DASHSCOPE_API_KEY"], mode = payload.Token, payload.Token, "managed_env"
		if selectedType := payload.ConfigFields["selectedType"]; selectedType != "" {
			changes[paths.Settings], err = mergeQwenSettings(paths.Settings, selectedType)
		}
	case "copilot_token_v1":
		env["COPILOT_GITHUB_TOKEN"], mode = payload.Token, "managed_env"
	case "antigravity_adc_v1":
		changes[s.adcPath(profile.ID)], err = normalizedAccountJSON(payload.RawJSON)
		env["AGY_ADC_AUTH"], env["GOOGLE_APPLICATION_CREDENTIALS"], mode = "true", s.adcPath(profile.ID), "managed_env"
	case "antigravity_oauth_token_v1":
		normalized := normalizeAntigravityOAuthToken(payload.Token)
		changes[s.adcPath(profile.ID)] = nil
		if s.keyring != nil && s.keyring.Available() {
			keyringChanges[accountKeyringTarget{Service: antigravityKeyringService, User: antigravityKeyringUser}] = &normalized
			if paths.StandaloneAuth != "" {
				if _, exists, rerr := accountRead(paths.StandaloneAuth, false, accountPayloadMaxBytes); rerr == nil && exists {
					changes[paths.StandaloneAuth] = []byte(normalized)
				}
			}
		} else {
			changes[paths.Auth] = []byte(normalized)
		}
	}
	if err != nil {
		return AccountSyncResult{}, err
	}
	if mode == "managed_env" {
		changes[s.envPath(profile.ID)], err = json.Marshal(env)
		if err != nil {
			return AccountSyncResult{}, err
		}
	}
	if accountVendor(profile) == "codex" {
		keyring, err := s.codexKeyring(paths)
		if err != nil {
			return AccountSyncResult{}, err
		}
		if keyring {
			warnings = append(warnings, codexKeyringGuidance)
		}
	}
	return s.mutate(ctx, profile, "push", mode, changes, keyringChanges, warnings, cwd, &payload, selected)
}

func (s *AccountSync) Clear(ctx context.Context, profile HarnessConfig, selected []string, cwd string) (AccountSyncResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.managedEnv(profile.ID); err != nil {
		return AccountSyncResult{}, err
	}
	vendor := accountVendor(profile)
	if vendor == "" {
		return AccountSyncResult{}, errors.New("this Harness has no account sync driver")
	}
	paths, err := s.resolve(profile)
	if err != nil {
		return AccountSyncResult{}, err
	}
	changes := accountChanges{s.envPath(profile.ID): nil}
	keyringChanges := accountKeyringChanges{}
	var warnings []string
	switch vendor {
	case "pi", "opencode":
		if len(selected) == 0 {
			warnings = append(warnings, "No provider selection supplied; existing native providers were preserved.")
		} else {
			obj, exists, err := accountReadObject(paths.Auth)
			if err != nil {
				return AccountSyncResult{}, err
			}
			for _, id := range selected {
				delete(obj, id)
			}
			if exists {
				changes[paths.Auth], err = json.Marshal(obj)
				if err != nil {
					return AccountSyncResult{}, err
				}
			}
		}
	case "copilot":
		// Copilot config also contains preferences and may use JSONC comments.
		// Remove recognized plaintext credentials from strict JSON without
		// deleting unrelated configuration or corrupting commented JSONC files.
		obj, exists, strictJSON, err := copilotReadConfig(paths.Auth)
		if err != nil {
			return AccountSyncResult{}, err
		}
		if exists && strictJSON {
			for _, key := range []string{"github_token", "githubToken", "oauth_token", "token"} {
				delete(obj, key)
			}
			changes[paths.Auth], err = json.Marshal(obj)
			if err != nil {
				return AccountSyncResult{}, err
			}
		} else if exists {
			warnings = append(warnings, "Copilot config.json uses JSONC comments and was preserved; managed environment was cleared.")
		}
	case "antigravity":
		changes[paths.Auth], changes[s.adcPath(profile.ID)] = nil, nil
		if paths.StandaloneAuth != "" {
			if _, exists, rerr := accountRead(paths.StandaloneAuth, false, accountPayloadMaxBytes); rerr == nil && exists {
				changes[paths.StandaloneAuth] = nil
			}
		}
		if s.keyring != nil && s.keyring.Available() {
			keyringChanges[accountKeyringTarget{Service: antigravityKeyringService, User: antigravityKeyringUser}] = nil
		}
		warnings = append(warnings, "Host ADC credentials are outside Node management and were preserved.")
	default:
		changes[paths.Auth] = nil
	}
	return s.mutate(ctx, profile, "clear", "", changes, keyringChanges, warnings, cwd, nil, nil)
}
