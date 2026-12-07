package platform

import (
	"encoding/json"
	"os"
	"runtime"
	"strings"
)

const (
	antigravityKeyringService    = "gemini"
	antigravityKeyringUser       = "antigravity"
	defaultAntigravityAuthMethod = "consumer"
)

type disabledAccountKeyring struct{}

func (disabledAccountKeyring) Available() bool                  { return false }
func (disabledAccountKeyring) Get(string, string) (string, bool, error) { return "", false, nil }
func (disabledAccountKeyring) Set(string, string, string) error { return nil }
func (disabledAccountKeyring) Delete(string, string) error      { return nil }

func headlessAntigravityForceFileStorage() bool {
	return runtime.GOOS != "windows" && runtime.GOOS != "darwin" &&
		os.Getenv("DBUS_SESSION_BUS_ADDRESS") == "" &&
		os.Getenv("AGY_CLI_FORCE_FILE_TOKEN_STORAGE") == ""
}

func defaultAccountKeyring() accountKeyring {
	if os.Getenv("AI_BUILDER_DISABLE_OS_KEYRING") == "1" {
		return disabledAccountKeyring{}
	}
	return newOSKeyring()
}

// accountKeyring abstracts the current OS user's native credential store for
// vendor CLIs (such as Antigravity's gemini:antigravity entry). Tests inject an
// in-memory implementation so host credentials are never touched.
type accountKeyring interface {
	Available() bool
	Get(service, user string) (string, bool, error)
	Set(service, user, secret string) error
	Delete(service, user string) error
}

type accountKeyringTarget struct {
	Service string
	User    string
}

type accountKeyringSnapshot struct {
	Service string `json:"service"`
	User    string `json:"user"`
	Absent  bool   `json:"absent"`
	Secret  string `json:"secret,omitempty"`
}

// nil pointer means delete; non-nil pointer sets the exact secret value.
type accountKeyringChanges map[accountKeyringTarget]*string

// normalizeAntigravityOAuthToken accepts:
// 1. Full Antigravity OAuth JSON: {"token":{"access_token":...,"refresh_token":"1//..."},"auth_method":...,"id_token_email":"..."}
// 2. Cockpit-Tools-style short JSON (object or 1-element array): {"email":"...","refresh_token":"1//..."}
// 3. Raw single-line refresh_token ("1//...") or opaque headless token.
// JSON inputs are compacted to a single canonical line so they fit cleanly into
// antigravity_oauth_token_v1 and match agy's keyring / token-file encoding.
func normalizeAntigravityOAuthToken(raw string) string {
	trimmed := strings.TrimSpace(strings.TrimPrefix(raw, "\ufeff"))
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []map[string]json.RawMessage
		if json.Unmarshal([]byte(trimmed), &list) == nil && len(list) == 1 && list[0] != nil {
			if encoded, err := json.Marshal(list[0]); err == nil {
				trimmed = string(encoded)
			}
		}
	}
	if strings.HasPrefix(trimmed, "{") {
		var obj map[string]json.RawMessage
		if json.Unmarshal([]byte(trimmed), &obj) == nil && obj != nil {
			// Normalize short {"email":"...","refresh_token":"..."} format into agy's {"token":{...},"id_token_email":"..."} schema.
			if _, hasToken := obj["token"]; !hasToken {
				if refresh := accountString(obj, "refresh_token"); refresh != "" {
					tokenObj := map[string]any{
						"refresh_token": refresh,
						"token_type":    "Bearer",
					}
					if access := accountString(obj, "access_token"); access != "" {
						tokenObj["access_token"] = access
					}
					if expiry := accountString(obj, "expiry"); expiry != "" {
						tokenObj["expiry"] = expiry
					}
					normalized := map[string]any{"token": tokenObj}
					email := accountString(obj, "id_token_email")
					if email == "" {
						email = accountString(obj, "email")
					}
					if email != "" {
						normalized["id_token_email"] = email
					}
					if method := strings.TrimSpace(accountString(obj, "auth_method")); method != "" {
						normalized["auth_method"] = method
					} else {
						normalized["auth_method"] = defaultAntigravityAuthMethod
					}
					if encoded, err := json.Marshal(normalized); err == nil {
						return string(encoded)
					}
				}
			} else if tok, err := accountJSONObject(obj["token"]); err == nil && strings.TrimSpace(accountString(tok, "refresh_token")) != "" && strings.TrimSpace(accountString(obj, "auth_method")) == "" {
				obj["auth_method"] = json.RawMessage(`"` + defaultAntigravityAuthMethod + `"`)
				if encoded, err := json.Marshal(obj); err == nil {
					if canonical, err := normalizedAccountJSON(encoded); err == nil {
						return string(canonical)
					}
					return string(encoded)
				}
			}
			if canonical, err := normalizedAccountJSON(json.RawMessage(trimmed)); err == nil {
				return string(canonical)
			}
		}
	}
	if strings.HasPrefix(trimmed, "1//") && !strings.ContainsAny(trimmed, "\r\n\x00 \t") {
		normalized := map[string]any{
			"auth_method": defaultAntigravityAuthMethod,
			"token": map[string]any{
				"refresh_token": trimmed,
				"token_type":    "Bearer",
			},
		}
		if encoded, err := json.Marshal(normalized); err == nil {
			return string(encoded)
		}
	}
	return trimmed
}

func antigravityTokenMeta(raw string) (email, authMethod, expiry string) {
	trimmed := strings.TrimSpace(strings.TrimPrefix(raw, "\ufeff"))
	if !strings.HasPrefix(trimmed, "{") {
		return "", "", ""
	}
	obj, err := accountJSONObject([]byte(trimmed))
	if err != nil {
		return "", "", ""
	}
	email = shortText(accountString(obj, "id_token_email"), 256)
	if email == "" {
		email = shortText(accountString(obj, "email"), 256)
	}
	authMethod = shortText(accountString(obj, "auth_method"), 128)
	if tok, err := accountJSONObject(obj["token"]); err == nil {
		expiry = shortText(accountString(tok, "expiry"), 128)
	}
	return email, authMethod, expiry
}

// antigravityStableTokenIdentity strips volatile hourly access_token/expiry
// fields when a refresh_token is present so routine agy token refreshes do not
// falsely mark a synced machine as locally drifted.
func antigravityStableTokenIdentity(raw string) string {
	normalized := normalizeAntigravityOAuthToken(raw)
	_, refresh, _ := antigravityTokenFields(normalized)
	if refresh == "" {
		return normalized
	}
	email, _, _ := antigravityTokenMeta(normalized)
	identity := map[string]string{"refresh_token": refresh}
	if email != "" {
		identity["id_token_email"] = email
	}
	encoded, err := json.Marshal(identity)
	if err != nil {
		return normalized
	}
	return string(encoded)
}
