package platform

import (
	_ "embed"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

//go:embed ai_builder_skill.md
var builtinAIBuilderSkill string

func prepareAIB(statePath string) (string, error) {
	dir := statePath + ".bin"
	if err := syncCheckPath(dir); err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	name := "aib"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	target := filepath.Join(dir, name)
	executable, err := os.Executable()
	if err != nil {
		return "", err
	}
	if same, err := os.Stat(target); err == nil {
		source, err := os.Stat(executable)
		if err == nil && os.SameFile(source, same) {
			return target, nil
		}
	}
	if err := syncCheckPath(target); err != nil {
		return "", err
	}
	if _, err := os.Stat(target); runtime.GOOS != "windows" && errors.Is(err, os.ErrNotExist) {
		if err := os.Link(executable, target); err == nil {
			return target, nil
		}
	}
	source, err := os.Open(executable)
	if err != nil {
		return "", err
	}
	defer source.Close()
	tmp, err := os.CreateTemp(dir, ".aib-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, copyErr := io.Copy(tmp, source)
	err = errors.Join(copyErr, tmp.Chmod(0700), tmp.Close())
	if err != nil {
		return "", err
	}
	if err := os.Rename(tmp.Name(), target); err != nil {
		return "", err
	}
	return target, nil
}
func (r *Runtime) runtimeProfile(profile HarnessConfig, c Command) (HarnessConfig, error) {
	endpoint, token := stringValue(c.Payload, "runtimeEndpoint"), stringValue(c.Payload, "sessionToken")
	if endpoint == "" && token == "" {
		return profile, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || u.Scheme != "https" && u.Scheme != "http" || len(token) != 38 || !strings.HasPrefix(token, "asess_") {
		return profile, errors.New("invalid session runtime endpoint or token")
	}
	var hosts []string
	if raw := c.Payload["gitProxyHosts"]; raw != nil {
		if err := decodeGitValue(raw, &hosts); err != nil || len(hosts) > 1023 {
			return profile, errors.New("invalid session Git proxy host list")
		}
		for _, host := range hosts {
			parsed, err := url.Parse("https://" + host)
			if err != nil || parsed.Host != host || parsed.Hostname() == "" || parsed.User != nil || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
				return profile, errors.New("invalid session Git proxy host")
			}
		}
	}
	profile.gitRelay = &runtimeGitRelay{endpoint: strings.TrimRight(endpoint, "/"), token: token, hosts: hosts}
	profile.runtimeEnv = map[string]string{"AIB_CLI_PATH": r.aibPath, "AIB_SESSION_ID": c.SessionID, "AIB_PROJECT_ID": stringValue(c.Payload, "projectId")}
	if r.store != nil {
		profile.runtimeEnv["AIB_SKILL_CACHE_DIR"] = cloudSkillStoragePath(r.store.path)
	}
	if r.aibPath != "" {
		profile.runtimeEnv["PATH"] = filepath.Dir(r.aibPath) + string(os.PathListSeparator) + os.Getenv("PATH")
	}
	return profile, nil
}
func builtinSkillPath(harness string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	var root string
	switch harness {
	case "codex":
		root = filepath.Join(home, ".agents", "skills")
	case "antigravity":
		root = filepath.Join(home, ".gemini", "config", "skills")
	case "pi":
		root = os.Getenv("PI_CODING_AGENT_DIR")
		if root == "" {
			root = filepath.Join(home, ".pi", "agent")
		}
		root = filepath.Join(syncExpandHome(root, home), "skills")
	default:
		return "", nil
	}
	return filepath.Join(root, "ai-builder", "SKILL.md"), nil
}
func (r *Runtime) provisionBuiltinSkill(harness string) error {
	p, err := builtinSkillPath(harness)
	if err != nil || p == "" {
		return err
	}
	return r.store.provisionBuiltinSkill(p)
}
func retireLegacyBuiltinSkill(skillsRoot string) {
	legacyDir := filepath.Join(skillsRoot, "ai-builder-memory")
	legacyFile := filepath.Join(legacyDir, "SKILL.md")
	if syncCheckPath(legacyFile) != nil {
		return
	}
	raw, err := os.ReadFile(legacyFile)
	if err != nil {
		return
	}
	content := string(raw)
	if !strings.Contains(content, "name: ai-builder-memory") || !strings.Contains(content, "# 共享记忆（AI Builder）") {
		return
	}
	entries, err := os.ReadDir(legacyDir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "SKILL.md" {
		return
	}
	_ = os.Remove(legacyFile)
	_ = os.Remove(legacyDir)
}
func (s *Store) provisionBuiltinSkill(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := syncCheckPath(path); err != nil {
		return err
	}
	retireLegacyBuiltinSkill(filepath.Dir(filepath.Dir(path)))
	old, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	hash := syncHash([]byte(builtinAIBuilderSkill))
	if err == nil && syncHash(old) != hash && syncHash(old) != s.data.BuiltinSkillHashes[path] {
		return nil
	}
	if err != nil || syncHash(old) != hash {
		if err := syncAtomic(path, []byte(builtinAIBuilderSkill)); err != nil {
			return err
		}
	}
	if s.data.BuiltinSkillHashes[path] == hash {
		return nil
	}
	if s.data.BuiltinSkillHashes == nil {
		s.data.BuiltinSkillHashes = map[string]string{}
	}
	s.data.BuiltinSkillHashes[path] = hash
	return s.saveLocked()
}
