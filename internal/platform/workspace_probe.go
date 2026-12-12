package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

type WorkspaceProbe struct {
	Roots      []string         `json:"roots"`
	CurrentCwd string           `json:"currentCwd,omitempty"`
	Entries    []WorkspaceEntry `json:"entries"`
	Workspace  *WorkspaceInfo   `json:"workspace,omitempty"`
	Truncated  bool             `json:"truncated,omitempty"`
}
type GitInfo struct {
	IsGitRepo            bool   `json:"isGitRepo"`
	GitBranch            string `json:"gitBranch,omitempty"`
	GitRemoteURL         string `json:"gitRemoteUrl,omitempty"`
	GitRemoteFingerprint string `json:"gitRemoteFingerprint,omitempty"`
	DirtyCount           int    `json:"dirtyCount"`
}
type WorkspaceEntry struct {
	GitInfo
	Name        string `json:"name"`
	Path        string `json:"path"`
	HasAgentsMD bool   `json:"hasAgentsMd"`
	SkillCount  int    `json:"skillCount"`
}
type WorkspaceSubrepo struct {
	GitInfo
	RelPath string `json:"relPath"`
}
type WorkspaceWorktree struct {
	Path   string `json:"path"`
	Branch string `json:"branch,omitempty"`
}
type WorkspaceSkill struct {
	Name string `json:"name"`
	Path string `json:"path"`
}
type WorkspaceLocalFiles struct {
	InstructionFiles []string         `json:"instructionFiles"`
	Skills           []WorkspaceSkill `json:"skills"`
	MCPFiles         []string         `json:"mcpFiles"`
}
type WorkspaceInfo struct {
	GitInfo
	Subrepos   []WorkspaceSubrepo  `json:"subrepos"`
	Worktrees  []WorkspaceWorktree `json:"worktrees"`
	LocalFiles WorkspaceLocalFiles `json:"localFiles"`
}

type probeBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *probeBuffer) Write(p []byte) (int, error) {
	limit := b.limit
	if limit == 0 {
		limit = 512 << 10
	}
	if b.buf.Len()+len(p) > limit {
		return 0, fmt.Errorf("Git output exceeds %d bytes; inspect a narrower directory", limit)
	}
	return b.buf.Write(p)
}
func (b *probeBuffer) String() string { return b.buf.String() }
func probeGit(ctx context.Context, cwd string, args ...string) (string, error) {
	base := []string{"--no-optional-locks", "-c", "core.fsmonitor=false", "-c", "core.untrackedCache=false", "-c", "core.worktree=" + cwd, "-C", cwd}
	cmd := exec.CommandContext(ctx, "git", append(base, args...)...)
	cmd.Env = gitEnvironment()
	var output probeBuffer
	// File names can exceed the small metadata budget even in ordinary monorepos.
	if len(args) > 0 && args[0] == "ls-files" {
		output.limit = 16 << 20
	}
	cmd.Stdout = &output
	cmd.Stderr = io.Discard
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s failed: %w", args[0], err)
	}
	return output.String(), nil
}

// Strip URL passwords, userinfo, query tokens and fragments before returning
// metadata. The same host/path fingerprint covers HTTPS and scp-style SSH.
func gitRemoteIdentity(remote string) (string, string) {
	remote = strings.TrimSpace(remote)
	u, err := url.Parse(remote)
	if err == nil && u.Scheme != "" && u.Host != "" {
		u.User = nil
		u.RawQuery = ""
		u.Fragment = ""
		return u.String(), strings.ToLower(u.Host) + strings.TrimSuffix(strings.TrimRight(u.Path, "/"), ".git")
	}
	if host, p, ok := strings.Cut(remote, ":"); ok && !strings.ContainsAny(host, "/\\") && p != "" {
		if at := strings.LastIndex(host, "@"); at >= 0 {
			host = host[at+1:]
		}
		p = strings.SplitN(strings.SplitN(p, "?", 2)[0], "#", 2)[0]
		return "git@" + host + ":" + p, strings.ToLower(host) + "/" + strings.TrimSuffix(strings.Trim(p, "/"), ".git")
	}
	return "", ""
}
func probePath(roots []string, p string) bool {
	v, err := filepath.EvalSymlinks(p)
	if err != nil {
		return false
	}
	for _, root := range roots {
		rel, err := filepath.Rel(root, v)
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return true
		}
	}
	return false
}
func probeFile(roots []string, cwd, rel string) bool {
	p := filepath.Join(cwd, rel)
	if !probePath(roots, p) {
		return false
	}
	info, err := os.Stat(p)
	return err == nil && info.Mode().IsRegular()
}
func probeGitFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 8193))
	if err != nil {
		return nil, err
	}
	if len(raw) > 8192 {
		return nil, errors.New("Git directory pointer exceeds 8 KiB")
	}
	return raw, nil
}
func probeGitDir(roots []string, gitDir string) error {
	for _, name := range []string{"HEAD", "config", "index", "refs", "objects", "packed-refs", "commondir"} {
		p := filepath.Join(gitDir, name)
		if _, err := os.Lstat(p); err == nil && !probePath(roots, p) {
			return errors.New("Git metadata symlink escapes allowed roots")
		}
	}
	commonDir := gitDir
	common := filepath.Join(gitDir, "commondir")
	if raw, err := probeGitFile(common); err == nil {
		dir := strings.TrimSpace(string(raw))
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(gitDir, dir)
		}
		if !probePath(roots, dir) {
			return errors.New("Git common directory escapes allowed roots")
		}
		commonDir = dir
		for _, name := range []string{"config", "refs", "objects", "packed-refs"} {
			p := filepath.Join(commonDir, name)
			if _, err := os.Lstat(p); err == nil && !probePath(roots, p) {
				return errors.New("Git common metadata symlink escapes allowed roots")
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	alt := filepath.Join(commonDir, "objects", "info", "alternates")
	if _, err := os.Lstat(alt); err == nil {
		if !probePath(roots, alt) {
			return errors.New("Git alternates escapes allowed roots")
		}
		raw, err := probeGitFile(alt)
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(raw), "\n") {
			line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			dir := line
			if !filepath.IsAbs(dir) {
				dir = filepath.Join(commonDir, "objects", dir)
			}
			if !probePath(roots, dir) {
				return errors.New("Git object alternate escapes allowed roots")
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
func probeRepository(roots []string, cwd string) (bool, error) {
	dot := filepath.Join(cwd, ".git")
	stat, err := os.Stat(dot)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !probePath(roots, dot) {
		return false, errors.New("Git metadata escapes allowed roots")
	}
	gitDir := dot
	if !stat.IsDir() {
		raw, err := probeGitFile(dot)
		if err != nil {
			return false, err
		}
		if len(raw) > 8192 || !strings.HasPrefix(string(raw), "gitdir: ") {
			return false, errors.New("invalid Git worktree metadata")
		}
		dir := strings.TrimSpace(strings.TrimPrefix(string(raw), "gitdir: "))
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(cwd, dir)
		}
		if !probePath(roots, dir) {
			return false, errors.New("Git worktree metadata escapes allowed roots")
		}
		gitDir = dir
	}
	if err := probeGitDir(roots, gitDir); err != nil {
		return false, err
	}
	return true, nil
}
func probeGitInfo(ctx context.Context, roots []string, cwd string) (GitInfo, error) {
	info := GitInfo{}
	isGit, err := probeRepository(roots, cwd)
	if err != nil || !isGit {
		return info, err
	}
	info.IsGitRepo = true
	branch, err := probeGit(ctx, cwd, "rev-parse", "--abbrev-ref", "HEAD")
	if err != nil { // Unborn repositories have a symbolic HEAD but no commit yet.
		branch, err = probeGit(ctx, cwd, "symbolic-ref", "--short", "HEAD")
		if err != nil {
			return info, err
		}
	}
	info.GitBranch = strings.TrimSpace(branch)
	remote, err := probeGit(ctx, cwd, "config", "--get", "remote.origin.url")
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return info, err
		}
	}
	info.GitRemoteURL, info.GitRemoteFingerprint = gitRemoteIdentity(remote)
	status, err := probeGit(ctx, cwd, "status", "--porcelain=v1", "-z", "--untracked-files=normal", "--ignore-submodules=all")
	if err != nil {
		return info, err
	}
	parts := strings.Split(status, "\x00")
	for i := 0; i < len(parts); i++ {
		if parts[i] == "" {
			continue
		}
		info.DirtyCount++
		if len(parts[i]) >= 2 && (strings.ContainsAny(parts[i][:2], "RC")) {
			i++
		}
	}
	return info, nil
}
func probeLocalFiles(roots []string, cwd string) (WorkspaceLocalFiles, error) {
	result := WorkspaceLocalFiles{InstructionFiles: []string{}, Skills: []WorkspaceSkill{}, MCPFiles: []string{}}
	for _, name := range []string{"AGENTS.md", "CLAUDE.md"} {
		if probeFile(roots, cwd, name) {
			result.InstructionFiles = append(result.InstructionFiles, name)
		}
	}
	for _, name := range []string{"mcp.json", ".mcp.json", ".agents/mcp.json"} {
		if probeFile(roots, cwd, name) {
			result.MCPFiles = append(result.MCPFiles, name)
		}
	}
	dir := filepath.Join(cwd, ".agents", "skills")
	if !probePath(roots, dir) {
		return result, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return result, err
	}
	for _, entry := range entries {
		rel := filepath.Join(".agents", "skills", entry.Name(), "SKILL.md")
		if probeFile(roots, cwd, rel) {
			result.Skills = append(result.Skills, WorkspaceSkill{Name: entry.Name(), Path: filepath.ToSlash(rel)})
		}
		if len(result.Skills) >= 512 {
			return result, errors.New("workspace contains more than 512 local skills")
		}
	}
	return result, nil
}
func (r *Runtime) workspaceProbe(c Command) (WorkspaceProbe, error) {
	result := WorkspaceProbe{Roots: append([]string(nil), r.cfg.Roots...), Entries: []WorkspaceEntry{}}
	if err := payloadKeys(c.Payload, "cwd", "scopeCwd", "projectId"); err != nil {
		return result, err
	}
	for _, key := range []string{"cwd", "scopeCwd", "projectId"} {
		if v, ok := c.Payload[key]; ok {
			if _, ok := v.(string); !ok {
				return result, fmt.Errorf("%s must be a string", key)
			}
		}
	}
	roots := r.cfg.Roots
	if stringValue(c.Payload, "projectId") != "" && stringValue(c.Payload, "scopeCwd") == "" {
		return result, errors.New("project probes require scopeCwd")
	}
	if scope := stringValue(c.Payload, "scopeCwd"); scope != "" {
		v, err := AllowedDirectory(roots, scope)
		if err != nil {
			return result, err
		}
		roots = []string{v}
		result.Roots = roots
	}
	ctx, cancel := context.WithTimeout(r.ctx, 9*time.Second)
	defer cancel()
	cwd := stringValue(c.Payload, "cwd")
	dirs := roots
	if cwd != "" {
		var err error
		cwd, err = AllowedDirectory(roots, cwd)
		if err != nil {
			return result, err
		}
		result.CurrentCwd = cwd
		dirs = []string{cwd}
	}
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return result, err
		}
		for _, entry := range entries {
			p := filepath.Join(dir, entry.Name())
			canonical, err := AllowedDirectory(roots, p)
			if err != nil {
				continue
			}
			if len(result.Entries) >= 512 {
				result.Truncated = true
				break
			}
			git, err := probeGitInfo(ctx, roots, canonical)
			if err != nil {
				return result, err
			}
			local, err := probeLocalFiles(roots, canonical)
			if err != nil {
				return result, err
			}
			result.Entries = append(result.Entries, WorkspaceEntry{GitInfo: git, Name: entry.Name(), Path: canonical, HasAgentsMD: probeFile(roots, canonical, "AGENTS.md"), SkillCount: len(local.Skills)})
		}
	}
	if cwd != "" {
		git, err := probeGitInfo(ctx, roots, cwd)
		if err != nil {
			return result, err
		}
		local, err := probeLocalFiles(roots, cwd)
		if err != nil {
			return result, err
		}
		ws := &WorkspaceInfo{GitInfo: git, LocalFiles: local, Subrepos: []WorkspaceSubrepo{}, Worktrees: []WorkspaceWorktree{}}
		candidates := append([]WorkspaceEntry(nil), result.Entries...)
		repoDir := filepath.Join(cwd, "repo")
		if canonical, err := AllowedDirectory(roots, repoDir); err == nil {
			entries, err := os.ReadDir(canonical)
			if err != nil {
				return result, err
			}
			for _, entry := range entries {
				if len(candidates) >= 1024 {
					result.Truncated = true
					break
				}
				p, err := AllowedDirectory(roots, filepath.Join(canonical, entry.Name()))
				if err == nil {
					g, err := probeGitInfo(ctx, roots, p)
					if err != nil {
						return result, err
					}
					candidates = append(candidates, WorkspaceEntry{GitInfo: g, Path: p})
				}
			}
		}
		seenWorktrees := map[string]bool{}
		collectWorktrees := func(repoPath string, includeMain bool) error {
			out, err := probeGit(ctx, repoPath, "worktree", "list", "--porcelain")
			if err != nil {
				return err
			}
			var current *WorkspaceWorktree
			for _, line := range strings.Split(out, "\n") {
				if p, ok := strings.CutPrefix(line, "worktree "); ok {
					current = nil
					if v, err := AllowedDirectory(roots, p); err == nil {
						if !includeMain && v == repoPath || seenWorktrees[v] {
							continue
						}
						seenWorktrees[v] = true
						ws.Worktrees = append(ws.Worktrees, WorkspaceWorktree{Path: v})
						current = &ws.Worktrees[len(ws.Worktrees)-1]
					}
				} else if b, ok := strings.CutPrefix(line, "branch "); ok && current != nil {
					current.Branch = strings.TrimPrefix(b, "refs/heads/")
				}
			}
			return nil
		}
		if git.IsGitRepo {
			if err := collectWorktrees(cwd, true); err != nil {
				return result, err
			}
		}
		for _, entry := range candidates {
			if entry.IsGitRepo {
				rel, _ := filepath.Rel(cwd, entry.Path)
				relSlash := filepath.ToSlash(rel)
				ws.Subrepos = append(ws.Subrepos, WorkspaceSubrepo{GitInfo: entry.GitInfo, RelPath: relSlash})
				if subLocal, err := probeLocalFiles(roots, entry.Path); err == nil {
					for _, f := range subLocal.InstructionFiles {
						ws.LocalFiles.InstructionFiles = append(ws.LocalFiles.InstructionFiles, relSlash+"/"+f)
					}
					for _, f := range subLocal.MCPFiles {
						ws.LocalFiles.MCPFiles = append(ws.LocalFiles.MCPFiles, relSlash+"/"+f)
					}
					for _, sk := range subLocal.Skills {
						if len(ws.LocalFiles.Skills) < 512 {
							ws.LocalFiles.Skills = append(ws.LocalFiles.Skills, WorkspaceSkill{Name: sk.Name, Path: relSlash + "/" + sk.Path})
						}
					}
				}
				_ = collectWorktrees(entry.Path, false)
			}
		}
		result.Workspace = ws
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return result, err
	}
	if len(raw) > 768<<10 {
		return result, errors.New("workspace metadata exceeds 768 KiB; probe a narrower directory")
	}
	return result, nil
}
