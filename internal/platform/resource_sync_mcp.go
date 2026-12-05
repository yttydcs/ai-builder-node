package platform

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/BurntSushi/toml"
)

var syncMCPName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)
var syncMCPEnv = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

// This cloud format accepts only an HTTP endpoint and optional bearer authentication.
type syncMCPConfig struct {
	Name              string `json:"name"`
	Transport         string `json:"transport"`
	URL               string `json:"url"`
	BearerToken       string `json:"bearerToken,omitempty"`
	BearerTokenEnvVar string `json:"bearerTokenEnvVar,omitempty"`
}

func syncMCPTarget(vendor string) HarnessSyncTarget {
	return HarnessSyncTarget{ID: vendor + "-user-mcp", Label: "User HTTP MCP servers (shared native Agent configuration)", Scopes: []string{"user"}, Kinds: []string{"json"}, MaxBytes: resourceSyncMaxBytes}
}

func decodeSyncMCP(raw []byte, vendor string) (syncMCPConfig, error) {
	var config syncMCPConfig
	if err := syncUniqueJSON(raw); err != nil {
		return config, errors.New("HTTP MCP configuration must be JSON with unique object keys")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&config) != nil || !syncMCPName.MatchString(config.Name) || config.Transport != "http" {
		return config, errors.New("HTTP MCP configuration requires name, transport http and url; unsupported fields are not accepted")
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return config, errors.New("HTTP MCP configuration must be an object")
	}
	for key := range fields {
		if key != "name" && key != "transport" && key != "url" && key != "bearerToken" && key != "bearerTokenEnvVar" {
			return config, errors.New("HTTP MCP configuration contains an unsupported field")
		}
	}
	if _, supplied := fields["bearerToken"]; supplied {
		if _, suppliedEnv := fields["bearerTokenEnvVar"]; suppliedEnv {
			return config, errors.New("bearerToken and bearerTokenEnvVar cannot both be supplied")
		}
		if config.BearerToken == "" || !utf8.Valid(raw) || len(config.BearerToken) > 4096 || strings.TrimSpace(config.BearerToken) != config.BearerToken || strings.ContainsFunc(config.BearerToken, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
			return config, errors.New("bearerToken must be nonempty UTF-8, at most 4096 bytes, without surrounding whitespace or ASCII control characters")
		}
	}
	if _, supplied := fields["bearerTokenEnvVar"]; supplied && config.BearerTokenEnvVar == "" {
		return config, errors.New("bearerTokenEnvVar must be omitted or a nonempty environment variable name")
	}
	u, err := url.Parse(config.URL)
	if err != nil || len(config.URL) > 4096 || strings.TrimSpace(config.URL) != config.URL || strings.ContainsAny(config.URL, "$#") || u.Host == "" || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return config, errors.New("HTTP MCP url must be an absolute endpoint without credentials, query, fragment or environment substitution")
	}
	loopback := strings.EqualFold(u.Hostname(), "localhost")
	if ip := net.ParseIP(u.Hostname()); ip != nil {
		loopback = ip.IsLoopback()
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && loopback) {
		return config, errors.New("HTTP MCP url requires HTTPS except for loopback HTTP")
	}
	if port := u.Port(); port != "" {
		value, err := strconv.Atoi(port)
		if err != nil || value < 1 || value > 65535 {
			return config, errors.New("HTTP MCP url port must be between 1 and 65535")
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return config, errors.New("HTTP MCP url cannot have an empty port")
	}
	if config.BearerTokenEnvVar != "" {
		if !syncMCPEnv.MatchString(config.BearerTokenEnvVar) || strings.HasPrefix(strings.ToUpper(config.BearerTokenEnvVar), "AI_BUILDER_") {
			return config, errors.New("bearerTokenEnvVar must name a dedicated environment variable outside the reserved AI_BUILDER_ prefix")
		}
		if vendor == "antigravity" {
			return config, errors.New("this Node cannot synchronize Antigravity bearer environment references; use a server without this reference or configure authentication in the native Agent")
		}
	}
	return config, nil
}

// Reject duplicate keys rather than silently choosing one of two conflicting
// server definitions. Depth is bounded independently of the content byte limit.
func syncUniqueJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var read func(int) error
	read = func(depth int) error {
		if depth > 32 {
			return errors.New("JSON nesting exceeds its limit")
		}
		token, err := d.Token()
		if err != nil {
			return err
		}
		delim, compound := token.(json.Delim)
		if !compound {
			return nil
		}
		if delim != '{' && delim != '[' {
			return errors.New("invalid JSON container")
		}
		seen := map[string]bool{}
		for d.More() {
			if delim == '{' {
				key, err := d.Token()
				if err != nil {
					return err
				}
				name, ok := key.(string)
				if !ok || seen[name] {
					return errors.New("duplicate JSON object key")
				}
				seen[name] = true
			}
			if err := read(depth + 1); err != nil {
				return err
			}
		}
		_, err = d.Token()
		return err
	}
	if err := read(0); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("JSON contains trailing data")
	}
	return nil
}

func syncMergeMCP(vendor string, old, fragment []byte) ([]byte, bool, error) {
	config, err := decodeSyncMCP(fragment, vendor)
	if err != nil {
		return nil, false, err
	}
	merged := map[string]any{}
	serversKey, endpointKey := "mcpServers", "url"
	if vendor == "codex" {
		serversKey = "mcp_servers"
		if len(old) > 0 {
			if _, err := toml.Decode(string(old), &merged); err != nil {
				return nil, false, errors.New("existing Codex settings are invalid TOML; repair them in the native editor")
			}
		}
	} else {
		if len(old) > 0 {
			if syncUniqueJSON(old) != nil {
				return nil, false, errors.New("existing native MCP configuration must be valid JSON with unique keys; repair it in the native editor")
			}
			d := json.NewDecoder(bytes.NewReader(old))
			d.UseNumber()
			if d.Decode(&merged) != nil || merged == nil {
				return nil, false, errors.New("existing native MCP configuration is not a JSON object")
			}
		}
		switch vendor {
		case "pi":
		case "antigravity":
			endpointKey = "serverUrl"
		default:
			return nil, false, errors.New("this harness has no verified HTTP MCP format")
		}
	}
	servers, exists := merged[serversKey]
	entries, ok := servers.(map[string]any)
	if exists && !ok {
		return nil, false, errors.New("existing native MCP servers must be an object")
	}
	if !exists {
		entries = map[string]any{}
	}
	if vendor == "pi" {
		for name := range entries {
			if name != config.Name && strings.ReplaceAll(name, "-", "_") == strings.ReplaceAll(config.Name, "-", "_") {
				return nil, false, errors.New("MCP name collides with an existing Pi server; choose another name")
			}
		}
	}
	previous, entryExists := entries[config.Name]
	entry := map[string]any{}
	if entryExists {
		var valid bool
		entry, valid = previous.(map[string]any)
		if !valid {
			return nil, false, errors.New("existing named MCP server is not an object")
		}
		if _, hasCommand := entry["command"]; hasCommand {
			return nil, false, errors.New("existing named MCP server uses another transport; choose a new name or change it in the native editor")
		}
		if vendor == "pi" && entry["type"] != nil && entry["type"] != "http" && entry["type"] != "streamable-http" {
			return nil, false, errors.New("existing named Pi MCP server is not HTTP")
		}
		if vendor == "antigravity" && entry["url"] != nil {
			if entry["serverUrl"] != nil {
				return nil, false, errors.New("existing named Antigravity MCP server has ambiguous endpoint fields")
			}
			endpointKey = "url"
		}
		endpointChanged := true
		if endpoint, supplied := entry[endpointKey]; supplied {
			previousURL, valid := endpoint.(string)
			if !valid || previousURL == "" {
				return nil, false, errors.New("existing named MCP endpoint is not a nonempty URL string")
			}
			endpointChanged = previousURL != config.URL
		}
		if endpointChanged && !syncMCPCanMoveAuthentication(vendor, entry, config.BearerToken != "" || config.BearerTokenEnvVar != "") {
			return nil, false, errors.New("changing this MCP endpoint would retain existing native authentication or extra headers; use a new server name or reconcile them in the native editor")
		}
	}
	desired := map[string]any{endpointKey: config.URL}
	headersKey, authorization := "headers", ""
	if vendor == "codex" {
		headersKey = "http_headers"
	}
	if config.BearerToken != "" {
		authorization = "Bearer " + config.BearerToken
	}
	if config.BearerTokenEnvVar != "" {
		if vendor == "codex" {
			desired["bearer_token_env_var"] = config.BearerTokenEnvVar
		} else {
			authorization = "Bearer ${" + config.BearerTokenEnvVar + "}"
		}
	}
	if authorization != "" {
		desired[headersKey] = map[string]any{"Authorization": authorization}
	}
	// Unknown fields require explicit approval on first use, even though merging
	// preserves them. A prior successful apply hash is tracked by the Controller.
	safe := !entryExists || reflect.DeepEqual(entry, desired)
	entry[endpointKey] = config.URL
	if authorization != "" {
		headers, hasHeaders := entry[headersKey]
		values, valid := headers.(map[string]any)
		if hasHeaders && !valid {
			return nil, false, errors.New("existing MCP headers are not an object")
		}
		if !hasHeaders {
			values = map[string]any{}
		}
		for key := range values {
			if strings.EqualFold(key, "Authorization") && key != "Authorization" {
				return nil, false, errors.New("existing MCP authorization header has different casing; reconcile it in the native editor")
			}
		}
		values["Authorization"] = authorization
		entry[headersKey] = values
		if vendor == "codex" {
			delete(entry, "bearer_token_env_var")
		}
	}
	if vendor == "codex" && config.BearerTokenEnvVar != "" {
		entry["bearer_token_env_var"] = config.BearerTokenEnvVar
		if values, ok := entry["http_headers"].(map[string]any); ok && len(values) == 1 {
			if _, ok := values["Authorization"].(string); ok {
				delete(entry, "http_headers")
			}
		}
	}
	entries[config.Name] = entry
	merged[serversKey] = entries
	var result []byte
	if vendor == "codex" {
		var out bytes.Buffer
		if toml.NewEncoder(&out).Encode(merged) != nil {
			return nil, false, errors.New("cannot encode merged native MCP TOML")
		}
		result = out.Bytes()
	} else {
		result, err = json.MarshalIndent(merged, "", "  ")
		if err != nil {
			return nil, false, errors.New("cannot encode merged native MCP JSON")
		}
		result = append(result, '\n')
	}
	if len(result) > resourceSyncMaxBytes {
		return nil, false, errors.New("merged native MCP configuration exceeds 64 KiB")
	}
	return result, safe, nil
}

func syncMCPCanMoveAuthentication(vendor string, entry map[string]any, explicitBearer bool) bool {
	for _, key := range []string{"bearer_token", "env_http_headers", "auth", "oauth", "authProviderType"} {
		if _, present := entry[key]; present {
			return false
		}
	}
	if _, present := entry["bearer_token_env_var"]; present && !(vendor == "codex" && explicitBearer) {
		return false
	}
	headersKey, otherHeadersKey := "headers", "http_headers"
	if vendor == "codex" {
		headersKey, otherHeadersKey = otherHeadersKey, headersKey
	}
	if _, present := entry[otherHeadersKey]; present {
		return false
	}
	if headers, present := entry[headersKey]; present {
		values, valid := headers.(map[string]any)
		if !explicitBearer || !valid {
			return false
		}
		for key, value := range values {
			if _, valid := value.(string); key != "Authorization" || !valid {
				return false
			}
		}
	}
	return true
}
