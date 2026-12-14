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
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const managedSyncConcurrency = 6

type repoManifest struct {
	PrimaryRemoteURL string      `json:"primaryRemoteUrl,omitempty"`
	DefaultBranch    string      `json:"defaultBranch,omitempty"`
	Subrepos         []repoEntry `json:"subrepos,omitempty"`
}
type repoEntry struct {
	RelPath       string `json:"relPath"`
	RemoteURL     string `json:"remoteUrl"`
	DefaultBranch string `json:"defaultBranch,omitempty"`
}
type gitCredential struct {
	Type     string `json:"type"`
	Username string `json:"username,omitempty"`
	Secret   string `json:"secret"`
}

type gitCredentialSet struct {
	Default gitCredential
	ByHost  map[string]gitCredential
}

func parseGitCredentials(payload map[string]any) (gitCredentialSet, error) {
	var set gitCredentialSet
	if value := payload["gitCredential"]; value != nil {
		if err := decodeGitValue(value, &set.Default); err != nil {
			return set, err
		}
	}
	if value := payload["gitCredentials"]; value != nil {
		var raw map[string]gitCredential
		if err := decodeGitValue(value, &raw); err != nil {
			return set, err
		}
		if len(raw) > 0 {
			set.ByHost = make(map[string]gitCredential, len(raw))
			for host, cred := range raw {
				key := strings.ToLower(strings.TrimSpace(host))
				if key != "" {
					set.ByHost[key] = cred
				}
			}
		}
	}
	return set, nil
}

func gitRemoteHost(remote string) (hostPort string, hostname string) {
	remote = strings.TrimSpace(remote)
	if remote == "" || filepath.IsAbs(remote) {
		return "", ""
	}
	if strings.Contains(remote, "://") {
		u, err := url.Parse(remote)
		if err != nil || u.Host == "" || u.Scheme == "file" {
			return "", ""
		}
		return strings.ToLower(u.Host), strings.ToLower(u.Hostname())
	}
	if hostPart, repoPath, ok := strings.Cut(remote, ":"); ok && repoPath != "" && strings.HasPrefix(hostPart, "git@") && !strings.ContainsAny(hostPart, "/\\") {
		h := strings.ToLower(strings.TrimPrefix(hostPart, "git@"))
		return h, h
	}
	return "", ""
}

func (s gitCredentialSet) forRemote(remote string) gitCredential {
	if len(s.ByHost) > 0 {
		hostPort, hostname := gitRemoteHost(remote)
		if hostPort != "" {
			if cred, ok := s.ByHost[hostPort]; ok && cred.Secret != "" {
				return cred
			}
		}
		if hostname != "" && hostname != hostPort {
			if cred, ok := s.ByHost[hostname]; ok && cred.Secret != "" {
				return cred
			}
		}
	}
	return s.Default
}

type gitAuthPool struct {
	creds    gitCredentialSet
	envs     map[string][]string
	proxy    *gitLoopback
	cleanups []func()
}

func newGitAuthPool(creds gitCredentialSet) *gitAuthPool {
	return &gitAuthPool{
		creds: creds,
		envs:  map[string][]string{},
	}
}

func (p *gitAuthPool) envFor(remote string) ([]string, error) {
	cred := p.creds.forRemote(remote)
	if env, ok := p.envs[remote]; ok {
		return env, nil
	}
	env, cleanup, err := p.gitAuth(remote, cred)
	if err != nil {
		return nil, err
	}
	p.envs[remote] = env
	p.cleanups = append(p.cleanups, cleanup)
	return env, nil
}

func (p *gitAuthPool) close() {
	for _, fn := range p.cleanups {
		fn()
	}
	p.cleanups = nil
	p.envs = nil
}

func managedSyncTimeout(subrepos int) time.Duration {
	d := 2*time.Minute + time.Duration(subrepos)*30*time.Second
	if d > 15*time.Minute {
		return 15 * time.Minute
	}
	return d
}

func decodeGitValue(value any, target any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, target)
}

// Resolve existing ancestors before creating anything, including symlink checks.
func (r *Runtime) gitDirectory(p string) (string, error) {
	if !filepath.IsAbs(p) {
		return "", errors.New("Git directory must be absolute")
	}
	p = filepath.Clean(p)
	ancestor := p
	for {
		if _, err := os.Lstat(ancestor); err == nil {
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(ancestor)
		if parent == ancestor {
			return "", errors.New("Git directory has no existing ancestor")
		}
		ancestor = parent
	}
	canonical, err := AllowedDirectory(r.cfg.Roots, ancestor)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(ancestor, p)
	if err != nil {
		return "", err
	}
	p = filepath.Join(canonical, rel)
	if err := os.MkdirAll(p, 0700); err != nil {
		return "", err
	}
	return AllowedDirectory(r.cfg.Roots, p)
}

func nonPlatformHostEnv() []string {
	env := []string{}
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		name := strings.ToUpper(key)
		if !strings.HasPrefix(name, "AI_BUILDER_") && !strings.HasPrefix(name, "AIB_") {
			env = append(env, entry)
		}
	}
	return env
}

func gitEnvironment() []string {
	env := []string{}
	for _, entry := range nonPlatformHostEnv() {
		key, _, _ := strings.Cut(entry, "=")
		if name := strings.ToUpper(key); !strings.HasPrefix(name, "GIT_") {
			env = append(env, entry)
		}
	}
	return append(env, "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1")
}

func sanitizeGitStderr(raw string) string {
	var line string
	for _, part := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "fatal:") || strings.HasPrefix(trimmed, "error:") {
			line = trimmed
			break
		}
		if line == "" {
			line = trimmed
		}
	}
	if line == "" {
		return ""
	}
	// Strip any embedded userinfo from URLs so diagnostics never leak credentials.
	for _, scheme := range []string{"https://", "http://", "ssh://"} {
		for idx := strings.Index(line, scheme); idx >= 0; {
			rest := line[idx+len(scheme):]
			end := strings.IndexAny(rest, " \t'\"<>")
			if end < 0 {
				end = len(rest)
			}
			authority := rest[:end]
			if at := strings.IndexByte(authority, '@'); at >= 0 {
				line = line[:idx+len(scheme)] + "***@" + rest[at+1:]
			}
			next := strings.Index(line[idx+len(scheme):], scheme)
			if next < 0 {
				break
			}
			idx += len(scheme) + next
		}
	}
	if len(line) > 240 {
		line = line[:240] + "..."
	}
	return line
}

func runGit(ctx context.Context, cwd string, env []string, input io.Reader, args ...string) (string, error) {
	var out gitOutputBuffer
	if err := runGitTo(ctx, cwd, env, input, &out, args...); err != nil {
		return "", err
	}
	return out.String(), nil
}

func runGitTo(ctx context.Context, cwd string, env []string, input io.Reader, out io.Writer, args ...string) error {
	base := []string{"-c", "core.hooksPath=", "-c", "core.fsmonitor=false", "-c", "credential.helper=", "-C", cwd}
	cmd := exec.CommandContext(ctx, "git", append(base, args...)...)
	cmd.Env = env
	if env == nil {
		cmd.Env = gitEnvironment()
	}
	cmd.Stdin = input
	var stderrBuf bytes.Buffer
	cmd.Stdout = out
	cmd.Stderr = &limitedWriter{w: &stderrBuf, limit: 4096}
	if err := cmd.Run(); err != nil {
		if detail := sanitizeGitStderr(stderrBuf.String()); detail != "" {
			return fmt.Errorf("git %s failed: %w (%s)", args[0], err, detail)
		}
		return fmt.Errorf("git %s failed: %w", args[0], err)
	}
	return nil
}

type limitedWriter struct {
	w     io.Writer
	limit int
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if l.limit <= 0 {
		return len(p), nil
	}
	n := len(p)
	if n > l.limit {
		p = p[:l.limit]
	}
	_, _ = l.w.Write(p)
	l.limit -= len(p)
	return n, nil
}

type gitOutputBuffer struct{ buffer bytes.Buffer }

func (b *gitOutputBuffer) Write(p []byte) (int, error) {
	if b.buffer.Len()+len(p) > 512<<10 {
		return 0, errors.New("Git output exceeds 512 KiB; choose a narrower workspace")
	}
	return b.buffer.Write(p)
}
func (b *gitOutputBuffer) String() string { return b.buffer.String() }

func (p *gitAuthPool) gitAuth(remote string, credential gitCredential) ([]string, func(), error) {
	env := gitEnvironment()
	noop := func() {}
	u, parseErr := url.Parse(remote)
	host, _ := gitRemoteHost(remote)
	if parseErr == nil && u.Scheme == "https" && host != "" && p.proxy != nil {
		settings := map[string]string{}
		if err := gitLoopbackRewrite(settings, "https://"+u.Host+"/", p.proxy.origin+"/"+p.proxy.key+"/"+host+"/", false); err != nil {
			return nil, nil, err
		}
		return convertGitEnv(env, settings), noop, nil
	}
	if credential.Secret == "" || host == "" {
		return env, noop, nil
	}
	if credential.Type == "ssh_key" && (strings.HasPrefix(remote, "git@") || parseErr == nil && u.Scheme == "ssh") {
		return memoryGitSSH(env, credential.Secret)
	}
	if credential.Type == "ssh_key" && parseErr == nil && u.Scheme == "https" {
		return env, noop, nil
	}
	if parseErr == nil && u.Scheme == "https" && (credential.Type == "api_key" || credential.Type == "password") {
		return legacyGitHTTPS(env, u, credential)
	}
	return nil, nil, errors.New("Git credential requires a matching HTTPS or SSH remote")
}

func (r *Runtime) bootstrapGitAuth(_ Command, creds gitCredentialSet) (*gitAuthPool, error) {
	return newGitAuthPool(creds), nil
}

func validGitRemote(remote string) bool {
	if remote == "" || strings.ContainsAny(remote, "\x00\r\n") || strings.HasPrefix(remote, "-") {
		return false
	}
	if filepath.IsAbs(remote) {
		return true
	}
	if strings.Contains(remote, "://") {
		u, err := url.Parse(remote)
		if err != nil || u.RawQuery != "" || u.Fragment != "" {
			return false
		}
		if u.Scheme == "file" {
			return u.User == nil && (u.Host == "" || u.Host == "localhost") && u.Path != ""
		}
		return u.Host != "" && (u.User == nil || u.Scheme == "ssh" && u.User.String() == "git") && (u.Scheme == "https" || u.Scheme == "http" || u.Scheme == "ssh" || u.Scheme == "git")
	}
	host, p, ok := strings.Cut(remote, ":")
	return ok && strings.HasPrefix(host, "git@") && !strings.ContainsAny(host, "/\\") && p != ""
}

func parseRepoManifest(value any) (repoManifest, error) {
	var manifest repoManifest
	if err := decodeGitValue(value, &manifest); err != nil {
		return manifest, err
	}
	if manifest.PrimaryRemoteURL == "" && len(manifest.Subrepos) == 0 {
		return manifest, errors.New("repoManifest requires a primary remote or subrepos")
	}
	if manifest.PrimaryRemoteURL != "" && !validGitRemote(manifest.PrimaryRemoteURL) {
		return manifest, errors.New("use a credential-free Git remote URL or absolute local repository path")
	}
	seen := []string{}
	for _, repo := range manifest.Subrepos {
		p := filepath.FromSlash(repo.RelPath)
		if p == "" || p == "." || filepath.IsAbs(p) || filepath.Clean(p) != p || p == ".." || strings.HasPrefix(p, ".."+string(filepath.Separator)) || strings.ContainsAny(repo.RelPath, "\\:") || !validGitRemote(repo.RemoteURL) {
			return manifest, errors.New("invalid subrepo path or remote")
		}
		for _, part := range strings.Split(repo.RelPath, "/") {
			if part == ".git" || strings.HasPrefix(part, ".aib-") {
				return manifest, errors.New("subrepo path uses a reserved directory")
			}
		}
		for _, prior := range seen {
			if repo.RelPath == prior || strings.HasPrefix(repo.RelPath, prior+"/") || strings.HasPrefix(prior, repo.RelPath+"/") {
				return manifest, errors.New("subrepo paths must not overlap")
			}
		}
		seen = append(seen, repo.RelPath)
	}
	return manifest, nil
}

func validateLocalGitSource(ctx context.Context, roots []string, canonical string) error {
	if _, err := os.Lstat(filepath.Join(canonical, ".git")); err == nil {
		info, err := probeGitInfo(ctx, roots, canonical)
		if err != nil {
			return err
		}
		if !info.IsGitRepo {
			return errors.New("local Git source is not a valid Git repository")
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if !probeFile(roots, canonical, "HEAD") {
		return errors.New("local Git source is not a valid Git repository")
	}
	return probeGitDir(roots, canonical)
}

func (r *Runtime) resolveRemoteSource(ctx context.Context, remote string) (string, error) {
	if !validGitRemote(remote) {
		return "", errors.New("invalid credential-free Git remote")
	}
	localSource := remote
	if u, err := url.Parse(remote); err == nil && u.Scheme == "file" {
		localSource = filepath.FromSlash(u.Path)
		if len(localSource) > 2 && localSource[0] == filepath.Separator && filepath.VolumeName(localSource[1:]) != "" {
			localSource = localSource[1:]
		}
		if !filepath.IsAbs(localSource) {
			return "", errors.New("local Git source must be absolute")
		}
	}
	if filepath.IsAbs(localSource) {
		canonical, err := AllowedDirectory(r.cfg.Roots, localSource)
		if err != nil {
			return "", fmt.Errorf("local Git source is outside allowed roots: %w", err)
		}
		if err := validateLocalGitSource(ctx, r.cfg.Roots, canonical); err != nil {
			return "", err
		}
		return canonical, nil
	}
	return remote, nil
}

func (r *Runtime) cloneRepository(ctx context.Context, cwd, resolvedRemote, branch string, env []string) error {
	cleanCwd := filepath.Clean(cwd)
	baseName := filepath.Base(cleanCwd)
	if baseName == "" || baseName == "." || baseName == ".." {
		return errors.New("invalid Git checkout directory")
	}
	parent, err := r.gitDirectory(filepath.Dir(cleanCwd))
	if err != nil {
		return err
	}
	if _, statErr := os.Lstat(cleanCwd); statErr == nil {
		if _, err := AllowedDirectory(r.cfg.Roots, cleanCwd); err != nil {
			return err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	target := filepath.Join(parent, baseName)
	tmpDir, err := os.MkdirTemp(parent, ".aib-clone-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	args := []string{"clone", "--single-branch", "--no-tags"}
	if branch != "" {
		args = append(args, "--branch", branch)
	}
	args = append(args, "--", resolvedRemote, tmpDir)
	if _, err := runGit(ctx, parent, env, nil, args...); err != nil {
		return err
	}
	if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("prepare checkout target: %w", err)
	}
	return os.Rename(tmpDir, target)
}

func (r *Runtime) cloneRepositoryIfMissing(ctx context.Context, cwd, remote, branch string, env []string) error {
	resolvedRemote, err := r.resolveRemoteSource(ctx, remote)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(filepath.Join(cwd, ".git")); errors.Is(err, os.ErrNotExist) {
		return r.cloneRepository(ctx, cwd, resolvedRemote, branch, env)
	} else if err != nil {
		return err
	}
	cwd, err = AllowedDirectory(r.cfg.Roots, cwd)
	if err != nil {
		return err
	}
	_, err = probeGitInfo(ctx, r.cfg.Roots, cwd)
	return err
}

func (r *Runtime) emitWorkspaceSyncProgress(sessionID, text string, completed, total int, relPath string) {
	if sessionID == "" || r.store == nil {
		return
	}
	id, _ := r.store.Credentials()
	if id == "" {
		return
	}
	data := map[string]any{
		"kind":      "workspace_repo_sync",
		"completed": completed,
		"total":     total,
	}
	if relPath != "" {
		data["relPath"] = relPath
	}
	_ = r.emit(sessionID, "notice", text, data)
}

func missingGitRepo(cwd string) bool {
	_, err := os.Lstat(filepath.Join(cwd, ".git"))
	return errors.Is(err, os.ErrNotExist)
}

func (r *Runtime) runManagedRepoManifest(ctx context.Context, sessionID, base string, manifest repoManifest, authPool *gitAuthPool, syncExisting bool) error {
	total := len(manifest.Subrepos)
	if manifest.PrimaryRemoteURL != "" {
		total++
	}
	if total == 0 {
		return nil
	}

	missingCount := 0
	if manifest.PrimaryRemoteURL != "" && missingGitRepo(base) {
		missingCount++
	}
	for _, repo := range manifest.Subrepos {
		if missingGitRepo(filepath.Join(base, filepath.FromSlash(repo.RelPath))) {
			missingCount++
		}
	}

	emitProgress := sessionID != "" && (missingCount > 0 || (syncExisting && total > 1))
	workers := min(managedSyncConcurrency, max(1, len(manifest.Subrepos)))
	if emitProgress {
		if missingCount > 0 {
			r.emitWorkspaceSyncProgress(sessionID, fmt.Sprintf("正在同步项目仓库（共 %d 个，待克隆 %d 个）...", total, missingCount), 0, total, "")
		} else {
			r.emitWorkspaceSyncProgress(sessionID, fmt.Sprintf("正在同步项目仓库（共 %d 个）...", total), 0, total, "")
		}
	}

	var completed atomic.Int32
	reportDone := func(relPath string, wasMissing bool) {
		done := int(completed.Add(1))
		if !emitProgress {
			return
		}
		if done == total {
			r.emitWorkspaceSyncProgress(sessionID, fmt.Sprintf("项目仓库同步完成（%d/%d）。", done, total), done, total, relPath)
			return
		}
		if wasMissing || done%4 == 0 {
			r.emitWorkspaceSyncProgress(sessionID, fmt.Sprintf("正在同步项目仓库（%d/%d）：%s", done, total, relPath), done, total, relPath)
		}
	}

	if manifest.PrimaryRemoteURL != "" {
		env, err := authPool.envFor(manifest.PrimaryRemoteURL)
		if err != nil {
			return err
		}
		wasMissing := missingGitRepo(base)
		var errPrimary error
		if syncExisting {
			errPrimary = r.syncRepository(ctx, base, manifest.PrimaryRemoteURL, manifest.DefaultBranch, env)
		} else {
			errPrimary = r.cloneRepositoryIfMissing(ctx, base, manifest.PrimaryRemoteURL, manifest.DefaultBranch, env)
		}
		if errPrimary != nil {
			return errPrimary
		}
		reportDone(".", wasMissing)
	} else {
		if _, err := r.gitDirectory(base); err != nil {
			return err
		}
	}

	if len(manifest.Subrepos) == 0 {
		return nil
	}

	type subrepoTask struct {
		relPath    string
		cwd        string
		remote     string
		branch     string
		env        []string
		wasMissing bool
	}
	tasks := make([]subrepoTask, 0, len(manifest.Subrepos))
	for _, repo := range manifest.Subrepos {
		if manifest.PrimaryRemoteURL != "" {
			if err := r.excludeGitPath(ctx, base, repo.RelPath+"/"); err != nil {
				return err
			}
		}
		env, err := authPool.envFor(repo.RemoteURL)
		if err != nil {
			return err
		}
		target := filepath.Join(base, filepath.FromSlash(repo.RelPath))
		if _, err := r.gitDirectory(filepath.Dir(target)); err != nil {
			return err
		}
		tasks = append(tasks, subrepoTask{
			relPath:    repo.RelPath,
			cwd:        target,
			remote:     repo.RemoteURL,
			branch:     repo.DefaultBranch,
			env:        env,
			wasMissing: missingGitRepo(target),
		})
	}

	syncCtx, syncCancel := context.WithCancel(ctx)
	defer syncCancel()

	taskCh := make(chan subrepoTask, len(tasks))
	for _, t := range tasks {
		taskCh <- t
	}
	close(taskCh)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range taskCh {
				if syncCtx.Err() != nil {
					return
				}
				var err error
				if syncExisting {
					err = r.syncRepository(syncCtx, task.cwd, task.remote, task.branch, task.env)
				} else {
					err = r.cloneRepositoryIfMissing(syncCtx, task.cwd, task.remote, task.branch, task.env)
				}
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("sync %s: %w", task.relPath, err)
						syncCancel()
					}
					errMu.Unlock()
					return
				}
				reportDone(task.relPath, task.wasMissing)
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func (r *Runtime) ensureManagedPrimary(c Command) (string, error) {
	r.gitMu.Lock()
	defer r.gitMu.Unlock()
	base, err := r.gitDirectory(stringValue(c.Payload, "cwd"))
	if err != nil {
		return "", err
	}
	if c.Payload["repoManifest"] == nil {
		return base, nil
	}
	manifest, err := parseRepoManifest(c.Payload["repoManifest"])
	if err != nil {
		return "", err
	}
	creds, err := parseGitCredentials(c.Payload)
	if err != nil {
		return "", err
	}
	authPool, err := r.bootstrapGitAuth(c, creds)
	if err != nil {
		return "", err
	}
	defer authPool.close()
	ctx, cancel := context.WithTimeout(r.ctx, managedSyncTimeout(len(manifest.Subrepos)))
	defer cancel()
	if err := r.runManagedRepoManifest(ctx, c.SessionID, base, manifest, authPool, false); err != nil {
		return "", err
	}
	return base, nil
}

func (r *Runtime) syncRepository(ctx context.Context, cwd, remote, branch string, env []string) error {
	var err error
	remote, err = r.resolveRemoteSource(ctx, remote)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(filepath.Join(cwd, ".git")); errors.Is(err, os.ErrNotExist) {
		return r.cloneRepository(ctx, cwd, remote, branch, env)
	} else if err != nil {
		return err
	}
	cwd, err = AllowedDirectory(r.cfg.Roots, cwd)
	if err != nil {
		return err
	}
	if _, err := probeGitInfo(ctx, r.cfg.Roots, cwd); err != nil {
		return err
	}
	status, err := runGit(ctx, cwd, nil, nil, "status", "--porcelain")
	if err != nil {
		return err
	}
	if status != "" {
		return errors.New("managed base is dirty; preserve its changes before syncing")
	}
	if _, err := runGit(ctx, cwd, env, nil, "remote", "set-url", "origin", remote); err != nil {
		return err
	}
	fetchArgs := []string{"fetch", "--prune", "--no-tags", "origin"}
	if branch != "" {
		fetchArgs = append(fetchArgs, "+refs/heads/"+branch+":refs/remotes/origin/"+branch)
	}
	if _, err := runGit(ctx, cwd, env, nil, fetchArgs...); err != nil {
		return err
	}
	ref := "refs/remotes/origin/HEAD"
	if branch != "" {
		ref = "refs/remotes/origin/" + branch
	}
	_, err = runGit(ctx, cwd, nil, nil, "reset", "--hard", ref)
	return err
}

func (r *Runtime) syncManaged(c Command) (string, error) {
	manifest, err := parseRepoManifest(c.Payload["repoManifest"])
	if err != nil {
		return "", err
	}
	creds, err := parseGitCredentials(c.Payload)
	if err != nil {
		return "", err
	}
	authPool, err := r.bootstrapGitAuth(c, creds)
	if err != nil {
		return "", err
	}
	defer authPool.close()
	ctx, cancel := context.WithTimeout(r.ctx, managedSyncTimeout(len(manifest.Subrepos)))
	defer cancel()
	dir, err := r.gitDirectory(stringValue(c.Payload, "cwd"))
	if err != nil {
		return "", err
	}
	base := filepath.Join(dir, "base")
	if err := r.runManagedRepoManifest(ctx, c.SessionID, base, manifest, authPool, true); err != nil {
		return "", err
	}
	return base, nil
}

func (r *Runtime) excludeGitPath(ctx context.Context, cwd, entry string) error {
	p, err := runGit(ctx, cwd, nil, nil, "rev-parse", "--git-path", "info/exclude")
	if err != nil {
		return err
	}
	p = strings.TrimSpace(p)
	if !filepath.IsAbs(p) {
		p = filepath.Join(cwd, p)
	}
	if _, err := r.gitDirectory(filepath.Dir(p)); err != nil {
		return err
	}
	if _, err := os.Lstat(p); err == nil && !probePath(r.cfg.Roots, p) {
		return errors.New("Git exclude file escapes roots")
	}
	raw, err := os.ReadFile(p)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	entry = "/" + strings.TrimPrefix(entry, "/")
	for _, line := range strings.Split(string(raw), "\n") {
		if line == entry {
			return nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, writeErr := io.WriteString(f, "\n"+entry+"\n")
	return errors.Join(writeErr, f.Close())
}

// Discover actual nested repos (including compound workspaces), without traversing
// Git internals, ignored worktree containers or symlinks.
func (r *Runtime) gitRepos(ctx context.Context, cwd string) ([]string, error) {
	repos := []string{}
	entries := 0
	err := filepath.WalkDir(cwd, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		entries++
		if entries > 100000 {
			return errors.New("workspace too large to inspect; choose a narrower directory")
		}
		if !d.IsDir() {
			return nil
		}
		if p != cwd && (d.Name() == ".git" || strings.HasPrefix(d.Name(), ".aib-") || d.Name() == "node_modules") {
			return filepath.SkipDir
		}
		if _, err := os.Lstat(filepath.Join(p, ".git")); err == nil {
			if _, err := AllowedDirectory(r.cfg.Roots, p); err != nil {
				return err
			}
			if _, err := probeGitInfo(ctx, r.cfg.Roots, p); err != nil {
				return err
			}
			repos = append(repos, p)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	})
	return repos, err
}

var errWorktreeRequiresGit = errors.New("worktree requires a Git repository")

func checkOutsideGitWorktree(cwd string) error {
	for dir := cwd; ; dir = filepath.Dir(dir) {
		if _, err := os.Lstat(filepath.Join(dir, ".git")); err == nil {
			return errors.New("unattended delegation inside a Git checkout requires the repository root as cwd")
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if dir == filepath.Dir(dir) {
			return nil
		}
	}
}

func (r *Runtime) createWorktree(c Command) (worktreeDir, worktreeBranch string, resultErr error) {
	if !safeID.MatchString(c.SessionID) {
		return "", "", errors.New("invalid worktree session ID")
	}
	if len(stringValue(c.Payload, "uncommittedPatch")) > 512<<10 {
		return "", "", errors.New("uncommittedPatch exceeds 512 KiB")
	}
	r.gitMu.Lock()
	defer r.gitMu.Unlock()
	source := stringValue(c.Payload, "cwd")
	mode := stringValue(c.Payload, "locationMode")
	if mode != "" && mode != "attached" && mode != "managed" {
		return "", "", errors.New("locationMode must be attached or managed")
	}
	managed := stringValue(c.Payload, "locationMode") == "managed"
	var target string
	if managed {
		var base string
		var err error
		if c.Payload["repoManifest"] == nil {
			dir, dirErr := r.gitDirectory(stringValue(c.Payload, "cwd"))
			if dirErr != nil {
				return "", "", dirErr
			}
			base, err = r.gitDirectory(filepath.Join(dir, "base"))
		} else {
			base, err = r.syncManaged(c)
			if err != nil && strings.Contains(err.Error(), "managed base is dirty") {
				// When the primary checkout has local edits or build artifacts, still allow
				// creating an isolated worktree from its current HEAD without wiping changes.
				base = filepath.Join(stringValue(c.Payload, "cwd"), "base")
				err = nil
			}
		}
		if err != nil {
			return "", "", err
		}
		source = base
		target = filepath.Join(stringValue(c.Payload, "cwd"), "worktrees", c.SessionID)
	} else {
		canonical, err := AllowedDirectory(r.cfg.Roots, source)
		if err != nil {
			return "", "", err
		}
		source = canonical
		target = filepath.Join(filepath.Dir(source), ".aib-worktrees", filepath.Base(source)+"-"+c.SessionID)
		for _, root := range r.cfg.Roots {
			if source == root {
				target = filepath.Join(source, ".aib-worktrees", c.SessionID)
				if _, err := os.Lstat(filepath.Join(source, ".git")); err == nil {
					if err := r.excludeGitPath(r.ctx, source, ".aib-worktrees/"); err != nil {
						return "", "", err
					}
				}
				break
			}
		}
	}
	ctx, cancel := context.WithTimeout(r.ctx, 2*time.Minute)
	defer cancel()
	repos, err := r.gitRepos(ctx, source)
	if err != nil {
		return "", "", err
	}
	if len(repos) == 0 {
		return "", "", errWorktreeRequiresGit
	}
	if _, err := r.gitDirectory(filepath.Dir(target)); err != nil {
		return "", "", err
	}
	branch := "aib/" + c.SessionID
	createFlag := "-B"
	x, err := executionOf(c)
	if err != nil {
		return "", "", err
	}
	if x.CaseID != "" {
		if len(repos) != 1 || repos[0] != source {
			return "", "", errors.New("expected one Case repository")
		}
		branch = "aib/case-" + x.CaseID
		createFlag = "-b"
	}
	created := []string{}
	success := false
	defer func() {
		if success {
			return
		}
		for i := len(created) - 1; i >= 0; i-- {
			_, removeErr := runGit(ctx, repos[i], nil, nil, "worktree", "remove", "--force", created[i])
			_, branchErr := runGit(ctx, repos[i], nil, nil, "branch", "-D", branch)
			resultErr = errors.Join(resultErr, removeErr, branchErr)
		}
	}()
	ref := stringValue(c.Payload, "caseGitRef")
	sharedBranch := ref != "" && !caseCommit(ref)
	if sharedBranch {
		ref = "refs/heads/" + strings.TrimPrefix(ref, "refs/heads/")
	}
	for _, repo := range repos {
		rel, _ := filepath.Rel(source, repo)
		dest := filepath.Join(target, rel)
		if rel != "." {
			if _, err := r.gitDirectory(filepath.Dir(dest)); err != nil {
				return "", "", err
			}
		}
		start := "HEAD"
		if sharedBranch && len(repos) > 1 {
			_, err := runGit(ctx, repo, nil, nil, "show-ref", "--verify", "--quiet", ref)
			var exit *exec.ExitError
			switch {
			case err == nil:
				start = ref
			case !errors.As(err, &exit) || exit.ExitCode() != 1:
				return "", "", err
			}
		} else if ref != "" && (rel == "." || len(repos) == 1) {
			start = ref
		}
		// Preserve the preceding checkout when a new Agent takes over the Case branch.
		previous := stringValue(c.Payload, "caseConflictHead")
		if candidate := stringValue(c.Payload, "caseCandidate"); candidate != "" {
			if previous != "" || x.CaseID == "" || !caseCommit(start) || !caseCommit(candidate) {
				return "", "", errors.New("invalid Case candidate")
			}
			if _, err := runGit(ctx, repo, nil, nil, "merge-base", "--is-ancestor", start, candidate); err != nil {
				return "", "", err
			}
			previous, start = candidate, candidate
		} else if previous != "" && (x.Attempt < 2 || !caseCommit(previous) || !caseCommit(start)) {
			return "", "", errors.New("invalid Case conflict retry")
		}
		if previous != "" {
			old, err := runGit(ctx, repo, nil, nil, "rev-parse", "--verify", "refs/heads/"+branch)
			if err != nil {
				return "", "", err
			}
			if strings.TrimSpace(old) != previous {
				return "", "", errors.New("conflicting Case candidate changed")
			}
			archive := fmt.Sprintf("%s-before-%d", branch, x.LeaseEpoch)
			if _, err = runGit(ctx, repo, nil, nil, "branch", "-m", branch, archive); err != nil {
				return "", "", err
			}
			defer func() {
				if !success {
					_, restoreErr := runGit(ctx, repo, nil, nil, "branch", "-m", archive, branch)
					resultErr = errors.Join(resultErr, restoreErr)
				}
			}()
		}
		if _, err := runGit(ctx, repo, nil, nil, "worktree", "add", createFlag, branch, dest, start); err != nil {
			return "", "", err
		}
		created = append(created, dest)
		if rel != "." && repos[0] == source {
			if err := r.excludeGitPath(ctx, target, filepath.ToSlash(rel)+"/"); err != nil {
				return "", "", err
			}
		}
	}
	if patch := stringValue(c.Payload, "uncommittedPatch"); patch != "" {
		if _, err := runGit(ctx, target, nil, strings.NewReader(patch), "apply", "--whitespace=nowarn", "-"); err != nil {
			return "", "", fmt.Errorf("apply uncommitted patch: %w", err)
		}
	}
	success = true
	return target, branch, nil
}

func (r *Runtime) cleanupGitWorktree(c Command) error {
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	r.gitMu.Lock()
	defer r.gitMu.Unlock()
	if err := payloadKeys(c.Payload, "cwd", "branch", "force", "keepBranch", "targetSessionId"); err != nil {
		return err
	}
	branch := stringValue(c.Payload, "branch")
	targetID := stringValue(c.Payload, "targetSessionId")
	if targetID == "" {
		targetID = c.SessionID
	}
	caseID, isCaseBranch := strings.CutPrefix(branch, "aib/case-")
	if !safeID.MatchString(targetID) || (!isCaseBranch && branch != "aib/"+targetID) || (isCaseBranch && !safeID.MatchString(caseID)) {
		return errors.New("cleanup requires this session's temporary aib branch")
	}
	rawCwd := stringValue(c.Payload, "cwd")
	matchesWorktreeName := func(container, name string) bool {
		if container != "worktrees" && container != ".aib-worktrees" {
			return false
		}
		if name == targetID || strings.HasSuffix(name, "-"+targetID) {
			return true
		}
		return isCaseBranch && (name == caseID || strings.HasSuffix(name, "-"+caseID))
	}
	cwd, err := AllowedDirectory(r.cfg.Roots, rawCwd)
	if err != nil {
		if isCaseBranch && errors.Is(err, os.ErrNotExist) {
			parentDir, parentErr := AllowedDirectory(r.cfg.Roots, filepath.Dir(rawCwd))
			if parentErr == nil && matchesWorktreeName(filepath.Base(parentDir), filepath.Base(rawCwd)) {
				return nil
			}
		}
		return err
	}
	container, name := filepath.Base(filepath.Dir(cwd)), filepath.Base(cwd)
	if !matchesWorktreeName(container, name) {
		return errors.New("cleanup requires a generated session worktree directory")
	}
	r.mu.Lock()
	active := false
	for _, session := range r.sessions {
		rel, err := filepath.Rel(cwd, session.cwd)
		if !session.closed && err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			active = true
			break
		}
	}
	r.mu.Unlock()
	if active {
		return errors.New("hibernate or close the session before removing its worktree")
	}
	ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
	defer cancel()
	repos, err := r.gitRepos(ctx, cwd)
	if err != nil {
		return err
	}
	if len(repos) == 0 {
		return errors.New("no Git worktrees found")
	}
	if _, err := os.Lstat(filepath.Join(cwd, ".git")); errors.Is(err, os.ErrNotExist) && !boolValue(c.Payload, "force") {
		err := filepath.WalkDir(cwd, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				for _, repo := range repos {
					if p == repo {
						return filepath.SkipDir
					}
				}
				return nil
			}
			return errors.New("workspace has uncommitted files outside its repositories; request force cleanup")
		})
		if err != nil {
			return err
		}
	}
	commons := map[string]string{}
	for _, repo := range repos {
		info, err := os.Stat(filepath.Join(repo, ".git"))
		if err != nil {
			return err
		}
		if info.IsDir() {
			return errors.New("refusing to remove a primary repository")
		}
		if !boolValue(c.Payload, "force") {
			status, err := runGit(ctx, repo, nil, nil, "status", "--porcelain")
			if err != nil {
				return err
			}
			if status != "" {
				return errors.New("worktree has uncommitted changes; commit them or request force cleanup")
			}
		}
		common, err := runGit(ctx, repo, nil, nil, "rev-parse", "--git-common-dir")
		if err != nil {
			return err
		}
		common = strings.TrimSpace(common)
		if !filepath.IsAbs(common) {
			common = filepath.Join(repo, common)
		}
		if !probePath(r.cfg.Roots, common) {
			return errors.New("Git common directory escapes roots")
		}
		commons[repo] = common
	}
	// Children must be detached before their parent workspace is removed.
	sort.Slice(repos, func(i, j int) bool { return len(repos[i]) > len(repos[j]) })
	for _, repo := range repos {
		args := []string{"--git-dir", commons[repo], "worktree", "remove"}
		if boolValue(c.Payload, "force") {
			args = append(args, "--force")
		}
		args = append(args, repo)
		if _, err := runGit(ctx, filepath.Dir(commons[repo]), nil, nil, args...); err != nil {
			return err
		}
		branches, err := runGit(ctx, filepath.Dir(commons[repo]), nil, nil, "--git-dir", commons[repo], "branch", "--list", branch)
		if err != nil {
			return err
		}
		if strings.TrimSpace(branches) != "" && !boolValue(c.Payload, "keepBranch") {
			if out, err := runGit(ctx, filepath.Dir(commons[repo]), nil, nil, "--git-dir", commons[repo], "branch", "-D", branch); err != nil {
				if !isCaseBranch || !strings.Contains(strings.ToLower(out+" "+err.Error()), "used by worktree") {
					return err
				}
			}
		}
	}
	if _, err := os.Lstat(cwd); err == nil {
		return os.RemoveAll(cwd)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

type GitDiffFile struct {
	Path      string `json:"path"`
	Status    string `json:"status"`
	Additions int    `json:"additions"`
	Deletions int    `json:"deletions"`
}
type GitDiff struct {
	CandidateCommit       string        `json:"candidateCommit,omitempty"`
	BaselineChanges       *[]string     `json:"baselineChanges,omitempty"`
	ReportedBaselineFiles *[]string     `json:"reportedBaselineFiles,omitempty"`
	Cwd                   string        `json:"cwd"`
	IsGitRepo             bool          `json:"isGitRepo"`
	Branch                string        `json:"branch"`
	Worktree              bool          `json:"worktree"`
	Files                 []GitDiffFile `json:"files"`
	Diff                  string        `json:"diff"`
	Truncated             bool          `json:"truncated"`
}

type gitDiffBuffer struct {
	limit     int
	buffer    bytes.Buffer
	truncated bool
}

func (b *gitDiffBuffer) Write(p []byte) (int, error) {
	n := len(p)
	remaining := b.limit - b.buffer.Len()
	if n > remaining {
		b.truncated = true
		p = p[:remaining]
	}
	_, err := b.buffer.Write(p)
	return n, err
}

func appendUntrackedFileDiff(repo, name string, diff *gitDiffBuffer) int {
	fullPath := filepath.Join(repo, filepath.FromSlash(name))
	info, err := os.Lstat(fullPath)
	if err != nil || !info.Mode().IsRegular() {
		return 0
	}
	slashName := filepath.ToSlash(name)
	if info.Size() == 0 {
		_, _ = fmt.Fprintf(diff, "diff --git a/%s b/%s\nnew file mode 100644\n", slashName, slashName)
		return 0
	}
	f, err := os.Open(fullPath)
	if err != nil {
		return 0
	}
	defer f.Close()
	const maxRead = 512 << 10
	raw, err := io.ReadAll(io.LimitReader(f, maxRead+1))
	if err != nil {
		return 0
	}
	if bytes.IndexByte(raw, 0) >= 0 {
		_, _ = fmt.Fprintf(diff, "diff --git a/%s b/%s\nnew file mode 100644\nBinary files /dev/null and b/%s differ\n", slashName, slashName, slashName)
		return 0
	}
	oversize := len(raw) > maxRead
	if oversize {
		raw = raw[:maxRead]
		diff.truncated = true
	}
	normalized := strings.ReplaceAll(strings.ToValidUTF8(string(raw), ""), "\r\n", "\n")
	trimmed := strings.TrimSuffix(normalized, "\n")
	lines := strings.Split(trimmed, "\n")
	lineCount := len(lines)
	_, _ = fmt.Fprintf(diff, "diff --git a/%s b/%s\nnew file mode 100644\n--- /dev/null\n+++ b/%s\n@@ -0,0 +1,%d @@\n", slashName, slashName, slashName, lineCount)
	for _, line := range lines {
		_, _ = diff.Write([]byte("+" + line + "\n"))
	}
	return lineCount
}

func (r *Runtime) gitDiff(c Command) (GitDiff, error) {
	if _, ok := c.Payload["caseBases"]; ok {
		return r.caseGitDiff(c)
	}
	result := GitDiff{Files: []GitDiffFile{}}
	if err := payloadKeys(c.Payload, "cwd"); err != nil {
		return result, err
	}
	cwd, err := AllowedDirectory(r.cfg.Roots, stringValue(c.Payload, "cwd"))
	if err != nil {
		return result, err
	}
	result.Cwd = cwd
	ctx, cancel := context.WithTimeout(r.ctx, 9*time.Second)
	defer cancel()
	repos, err := r.gitRepos(ctx, cwd)
	if err != nil {
		return result, err
	}
	diff := gitDiffBuffer{limit: 256 << 10}
	for _, repo := range repos {
		result.IsGitRepo = true
		hasHead := true
		branch, err := runGit(ctx, repo, nil, nil, "rev-parse", "--abbrev-ref", "HEAD")
		if err != nil {
			hasHead = false
			branch, err = runGit(ctx, repo, nil, nil, "symbolic-ref", "--quiet", "--short", "HEAD")
			if err != nil {
				branch = "HEAD"
			}
		}
		if result.Branch == "" {
			result.Branch = strings.TrimSpace(branch)
		}
		info, err := os.Stat(filepath.Join(repo, ".git"))
		if err != nil {
			return result, err
		}
		result.Worktree = result.Worktree || !info.IsDir()
		status, err := runGit(ctx, repo, nil, nil, "status", "--porcelain=v1", "-z", "--untracked-files=all")
		if err != nil {
			return result, err
		}
		counts := map[string][2]int{}
		if hasHead {
			numstat, err := runGit(ctx, repo, nil, nil, "diff", "--no-ext-diff", "--no-textconv", "--numstat", "-z", "HEAD")
			if err != nil {
				return result, err
			}
			parts := strings.Split(numstat, "\x00")
			for i := 0; i < len(parts); i++ {
				fields := strings.SplitN(parts[i], "\t", 3)
				if len(fields) != 3 {
					continue
				}
				name := fields[2]
				if name == "" && i+2 < len(parts) {
					name = parts[i+2]
					i += 2
				}
				a, _ := strconv.Atoi(fields[0])
				d, _ := strconv.Atoi(fields[1])
				counts[name] = [2]int{a, d}
			}
		}
		rel, _ := filepath.Rel(cwd, repo)
		if rel != "." {
			_, _ = diff.Write([]byte("\n# Repository: " + filepath.ToSlash(rel) + "\n"))
		}
		if hasHead {
			cmd := exec.CommandContext(ctx, "git", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=", "-C", repo, "diff", "--no-ext-diff", "--no-textconv", "HEAD")
			cmd.Env = gitEnvironment()
			cmd.Stdout = &diff
			cmd.Stderr = io.Discard
			if err := cmd.Run(); err != nil {
				return result, fmt.Errorf("git diff failed: %w", err)
			}
		}
		parts := strings.Split(status, "\x00")
		for i := 0; i < len(parts); i++ {
			part := parts[i]
			if len(part) < 4 {
				continue
			}
			name := part[3:]
			st := strings.TrimSpace(part[:2])
			count := counts[name]
			if st == "??" {
				count[0] = appendUntrackedFileDiff(repo, name, &diff)
			}
			result.Files = append(result.Files, GitDiffFile{Path: filepath.ToSlash(filepath.Join(rel, name)), Status: st, Additions: count[0], Deletions: count[1]})
			if strings.ContainsAny(part[:2], "RC") {
				i++
			}
		}
	}
	result.Diff = strings.ToValidUTF8(diff.buffer.String(), "")
	result.Truncated = diff.truncated
	raw, err := json.Marshal(result)
	if err != nil {
		return result, err
	}
	if len(raw) > 768<<10 {
		return result, errors.New("Git diff metadata exceeds 768 KiB; choose a narrower workspace")
	}
	return result, nil
}
