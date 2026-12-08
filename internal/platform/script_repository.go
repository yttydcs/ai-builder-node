package platform

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type scriptCheckout struct{ source, target string }

func (r *Runtime) lockAttachedScript(ctx context.Context, cwd string) (func(), error) {
	key := cwd
	if runtime.GOOS == "windows" {
		key = strings.ToLower(key)
	}
	r.mu.Lock()
	if r.scriptDirectories == nil {
		r.scriptDirectories = map[string]*scriptDirectoryGate{}
	}
	gate := r.scriptDirectories[key]
	if gate == nil {
		gate = &scriptDirectoryGate{held: make(chan struct{}, 1)}
		r.scriptDirectories[key] = gate
	}
	gate.refs++
	r.mu.Unlock()
	drop := func() {
		r.mu.Lock()
		gate.refs--
		if gate.refs == 0 {
			delete(r.scriptDirectories, key)
		}
		r.mu.Unlock()
	}
	select {
	case gate.held <- struct{}{}:
		return func() { <-gate.held; drop() }, nil
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	}
}

type scriptDirectoryGate struct {
	held chan struct{}
	refs int
}

func (r *Runtime) prepareScriptRepo(ctx context.Context, in scriptLaunch) (cwd, commit string, cleanup func() error, resultErr error) {
	branch := in.Branch
	if branch == "" && in.RepoManifest != nil {
		branch = in.RepoManifest.DefaultBranch
	}
	switch in.LocationMode {
	case "attached":
		canonical, err := AllowedDirectory(r.cfg.Roots, in.Cwd)
		if err != nil {
			return "", "", nil, err
		}
		release, err := r.lockAttachedScript(ctx, canonical)
		if err != nil {
			return "", "", nil, err
		}
		success := false
		defer func() {
			if !success {
				release()
			}
		}()
		if branch != "" {
			name, err := runGit(ctx, canonical, nil, nil, "symbolic-ref", "--short", "HEAD")
			if err != nil || strings.TrimSpace(name) != branch {
				return "", "", nil, errors.New("Attached checkout is on a different branch; use the current branch or a managed location.")
			}
		}
		sha, err := runGit(ctx, canonical, nil, nil, "rev-parse", "--verify", "HEAD^{commit}")
		if err != nil {
			return "", "", nil, err
		}
		success = true
		return canonical, strings.TrimSpace(sha), func() error { release(); return nil }, nil
	case "managed":
		return r.managedScriptRepo(ctx, in, branch)
	default:
		return "", "", nil, errors.New("Repo scripts require an attached or managed location.")
	}
}

func (r *Runtime) managedScriptRepo(ctx context.Context, in scriptLaunch, branch string) (cwd, commit string, cleanup func() error, resultErr error) {
	manifest, err := parseRepoManifest(in.RepoManifest)
	if err != nil {
		return "", "", nil, err
	}
	if !aibScriptID(in.RunID, "srun_") {
		return "", "", nil, errors.New("Invalid script worktree ID.")
	}
	r.gitMu.Lock()
	defer r.gitMu.Unlock()
	normalizedByHost := map[string]gitCredential{}
	for host, cred := range in.GitCredentials {
		if k := strings.ToLower(strings.TrimSpace(host)); k != "" {
			normalizedByHost[k] = cred
		}
	}
	authPool := newGitAuthPool(gitCredentialSet{Default: in.GitCredential, ByHost: normalizedByHost})
	defer authPool.close()
	if in.GitBootstrapProxy {
		relay, err := startBootstrapGitRelay(in.RuntimeEndpoint, "/api/v1/runtime/script-git-proxy", "Bearer "+in.SessionToken)
		if err != nil {
			return "", "", nil, err
		}
		authPool.proxy = relay
		authPool.cleanups = append(authPool.cleanups, relay.close)
	}
	root, err := r.gitDirectory(in.Cwd)
	if err != nil {
		return "", "", nil, err
	}
	parent, err := r.gitDirectory(filepath.Join(root, "worktrees"))
	if err != nil {
		return "", "", nil, err
	}
	target := filepath.Join(parent, in.RunID)
	if _, err = os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = errors.New("The script worktree already exists.")
		}
		return "", "", nil, err
	}
	var checkouts []scriptCheckout
	compound := manifest.PrimaryRemoteURL == ""
	clean := func() error {
		ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		var errorsSeen error
		for i := len(checkouts) - 1; i >= 0; i-- {
			checkout := checkouts[i]
			_, err := runGit(ctx, checkout.source, nil, nil, "worktree", "remove", "--force", "--", checkout.target)
			errorsSeen = errors.Join(errorsSeen, err)
		}
		if compound && errorsSeen == nil {
			errorsSeen = removeScriptDirectory(target)
		}
		return errorsSeen
	}
	success := false
	defer func() {
		if !success {
			resultErr = errors.Join(resultErr, clean())
		}
	}()
	repos := manifest.Subrepos
	if !compound {
		repos = append([]repoEntry{{RemoteURL: manifest.PrimaryRemoteURL, DefaultBranch: branch}}, repos...)
	}
	for i, repo := range repos {
		source := filepath.Join(root, "base", filepath.FromSlash(repo.RelPath))
		dest := filepath.Join(target, filepath.FromSlash(repo.RelPath))
		if _, err = r.gitDirectory(filepath.Dir(dest)); err != nil {
			return "", "", nil, err
		}
		env, err := authPool.envFor(repo.RemoteURL)
		if err != nil {
			return "", "", nil, err
		}
		if err = r.cloneRepositoryIfMissing(ctx, source, repo.RemoteURL, repo.DefaultBranch, env); err != nil {
			return "", "", nil, err
		}
		remote, err := r.resolveRemoteSource(ctx, repo.RemoteURL)
		if err != nil {
			return "", "", nil, err
		}
		ref := "HEAD"
		if repo.DefaultBranch != "" {
			ref = "refs/heads/" + repo.DefaultBranch
		}
		if _, err = runGit(ctx, source, env, nil, "fetch", "--no-tags", "--", remote, ref); err != nil {
			return "", "", nil, err
		}
		sha, err := runGit(ctx, source, nil, nil, "rev-parse", "--verify", "FETCH_HEAD^{commit}")
		if err != nil {
			return "", "", nil, err
		}
		sha = strings.TrimSpace(sha)
		if _, err = runGit(ctx, source, nil, nil, "worktree", "add", "--detach", "--", dest, sha); err != nil {
			return "", "", nil, err
		}
		checkouts = append(checkouts, scriptCheckout{source: source, target: dest})
		if i == 0 {
			commit = sha
		}
	}
	success = true
	return target, commit, func() error {
		r.gitMu.Lock()
		defer r.gitMu.Unlock()
		return clean()
	}, nil
}
