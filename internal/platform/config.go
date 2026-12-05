package platform

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type Config struct {
	ControllerURL             string          `json:"controllerUrl"`
	AllowInsecureHTTP         bool            `json:"allowInsecureHTTP,omitempty"`
	Name                      string          `json:"name"`
	DataRoot                  string          `json:"dataRoot,omitempty"`
	AllowedRoots              []string        `json:"allowedRoots,omitempty"`
	WorkspaceDir              string          `json:"workspaceDir,omitempty"`
	StorageDir                string          `json:"storageDir,omitempty"`
	CacheDir                  string          `json:"cacheDir,omitempty"`
	Roots                     []string        `json:"roots,omitempty"`
	Capacity                  int             `json:"capacity"`
	Harnesses                 []HarnessConfig `json:"harnesses"`
	DisableAutoDiscovery      bool            `json:"disableAutoDiscovery,omitempty"`
	PollIntervalMS            int             `json:"pollIntervalMs,omitempty"`
	HeartbeatIntervalMS       int             `json:"heartbeatIntervalMs,omitempty"`
	IdleSessionTimeoutSeconds int             `json:"idleSessionTimeoutSeconds,omitempty"`
}

var safeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func LoadConfig(path string) (Config, error) {
	var c Config
	f, err := os.Open(path)
	if err != nil {
		return c, fmt.Errorf("open node configuration: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return c, err
	}
	if !info.Mode().IsRegular() {
		return c, errors.New("node configuration must be a regular JSON file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil {
		return c, err
	}
	if len(raw) > 1<<20 {
		return c, errors.New("node configuration exceeds 1 MiB")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, fmt.Errorf("decode node configuration: %w", err)
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return c, errors.New("node configuration must contain one JSON object")
	}
	if err := c.Validate(); err != nil {
		return c, err
	}
	return c, nil
}

func (c *Config) Validate() error {
	u, err := url.Parse(c.ControllerURL)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return errors.New("controllerUrl must be an http(s) origin without credentials, query or fragment")
	}
	if u.Path != "" && u.Path != "/" {
		return errors.New("controllerUrl must be an origin; /api/v1 is appended automatically")
	}
	if u.Scheme == "http" && !c.AllowInsecureHTTP {
		ip := net.ParseIP(u.Hostname())
		if !strings.EqualFold(u.Hostname(), "localhost") && (ip == nil || !ip.IsLoopback()) {
			return errors.New("non-loopback controllerUrl requires HTTPS or explicit local allowInsecureHTTP for a trusted network")
		}
	}
	c.ControllerURL = strings.TrimSuffix(c.ControllerURL, "/")
	if strings.TrimSpace(c.Name) == "" || len(c.Name) > 128 {
		return errors.New("name must be 1..128 characters")
	}
	if c.Capacity < 1 || c.Capacity > 256 {
		return errors.New("capacity must be 1..256")
	}
	for _, dir := range []struct {
		name string
		path *string
	}{{"dataRoot", &c.DataRoot}, {"workspaceDir", &c.WorkspaceDir}, {"storageDir", &c.StorageDir}, {"cacheDir", &c.CacheDir}} {
		if *dir.path != "" {
			resolved, err := canonicalDirectory(*dir.path)
			if err != nil {
				return fmt.Errorf("%s: %w", dir.name, err)
			}
			*dir.path = resolved
		}
	}
	for _, dirs := range []struct {
		name  string
		paths *[]string
	}{{"allowedRoots", &c.AllowedRoots}, {"roots", &c.Roots}} {
		resolved := append([]string(nil), (*dirs.paths)...)
		for i, p := range resolved {
			dir, err := canonicalDirectory(p)
			if err != nil {
				return fmt.Errorf("%s[%d]: %w", dirs.name, i, err)
			}
			resolved[i] = dir
		}
		*dirs.paths = resolved
	}
	c.Harnesses = mergeHarnessProfiles(c.Harnesses, !c.DisableAutoDiscovery)
	seen := map[string]bool{}
	for i, h := range c.Harnesses {
		if !safeID.MatchString(h.ID) || seen[h.ID] {
			return fmt.Errorf("harnesses[%d] needs a unique safe id", i)
		}
		seen[h.ID] = true
		if h.Name == "" || h.Command == "" || strings.ContainsAny(h.Command, "\x00\r\n") {
			return fmt.Errorf("harness %q needs a name and executable", h.ID)
		}
		if h.Protocol != "acp" && h.Protocol != "codex-app-server" && h.Protocol != "pi-rpc" {
			return fmt.Errorf("harness %q has unsupported protocol", h.ID)
		}
		if _, err := h.startupTimeout(); err != nil {
			return fmt.Errorf("harness %q: %w", h.ID, err)
		}
		for _, a := range h.Args {
			if strings.ContainsRune(a, 0) {
				return fmt.Errorf("harness %q has a NUL argument", h.ID)
			}
		}
	}
	if c.PollIntervalMS == 0 {
		c.PollIntervalMS = 1000
	}
	if c.PollIntervalMS < 50 || c.PollIntervalMS > 60000 {
		return errors.New("pollIntervalMs must be 50..60000")
	}
	if c.HeartbeatIntervalMS == 0 {
		c.HeartbeatIntervalMS = 5000
	}
	if c.HeartbeatIntervalMS < 100 || c.HeartbeatIntervalMS > 15000 {
		return errors.New("heartbeatIntervalMs must be 100..15000")
	}
	if c.IdleSessionTimeoutSeconds == 0 {
		c.IdleSessionTimeoutSeconds = 900
	}
	if c.IdleSessionTimeoutSeconds > 86400 {
		return errors.New("idleSessionTimeoutSeconds must not exceed 86400")
	}
	return nil
}

func canonicalDirectory(p string) (string, error) {
	if !filepath.IsAbs(p) {
		return "", errors.New("directory must be absolute")
	}
	v, e := evalNodeSymlinks(p)
	if e != nil {
		return "", fmt.Errorf("resolve directory: %w", e)
	}
	info, e := os.Stat(v)
	if e != nil || !info.IsDir() {
		return "", errors.New("directory does not exist")
	}
	return filepath.Clean(v), nil
}

func AllowedDirectory(roots []string, p string) (string, error) {
	v, e := canonicalDirectory(p)
	if e != nil {
		return "", e
	}
	for _, r := range roots {
		if _, ok := pathWithin(r, v); ok {
			return v, nil
		}
	}
	return "", errors.New("cwd is outside locally configured roots after symlink resolution")
}

func Presets() []HarnessConfig {
	return []HarnessConfig{
		{ID: "codex", Name: "Codex", Protocol: "codex-app-server", Command: "codex", Args: []string{"app-server", "--listen", "stdio://"}},
		{ID: "antigravity", Name: "Antigravity CLI", Protocol: "acp", Command: "agy", Args: []string{"acp"}},
		{ID: "claude", Name: "Claude ACP", Protocol: "acp", Command: "claude-agent-acp", Args: []string{}},
		{ID: "opencode", Name: "OpenCode", Protocol: "acp", Command: "opencode", Args: []string{"acp"}},
		{ID: "copilot", Name: "Copilot CLI", Protocol: "acp", Command: "copilot", Args: []string{"--acp", "--stdio"}},
		{ID: "qwen", Name: "Qwen Code", Protocol: "acp", Command: "qwen", Args: []string{"--acp"}},
		{ID: "pi", Name: "Pi", Protocol: "pi-rpc", Command: "pi", Args: []string{"--mode", "rpc"}, StartupTimeoutSeconds: 120},
	}
}

func (h HarnessConfig) startupTimeout() (time.Duration, error) {
	seconds := h.StartupTimeoutSeconds
	if seconds < 0 || seconds > 180 {
		return 0, errors.New("startupTimeoutSeconds must be 0 (30-second default) or 1..180")
	}
	if seconds == 0 {
		seconds = 30
	}
	return time.Duration(seconds) * time.Second, nil
}

func Discover(configs []HarnessConfig) []Harness {
	return discoverProfiles(configs, true)
}

func discoverProfiles(configs []HarnessConfig, automatic bool) []Harness {
	result := make([]Harness, 0, len(configs))
	for _, c := range configs {
		h := Harness{ID: c.ID, Name: c.Name, Protocol: c.Protocol, Reason: "Executable found; login/provider readiness is unverified until session startup.", Capabilities: Capabilities{Prompt: true, Interrupt: true, Permissions: c.Protocol != "pi-rpc", Resume: c.Protocol == "codex-app-server" || c.Protocol == "pi-rpc"}}
		_, err := resolveExecutable(c.Command, automatic)
		h.Available = err == nil
		h.Capabilities.Inspect = h.Available
		if err != nil {
			h.Reason = "Executable not found; install and sign in locally, then configure its executable path."
			if c.ID == "claude" && c.Command == "claude-agent-acp" {
				if _, nativeErr := resolveExecutable("claude", automatic); nativeErr == nil {
					h.Reason = "Claude CLI was found, but its public ACP adapter is missing; install/configure claude-agent-acp locally."
				}
			}
			h.Capabilities = Capabilities{}
		}
		result = append(result, h)
	}
	return result
}
