package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const workspaceBaselineFile = ".aib-workspace-baseline.json"

var workspaceIDPattern = regexp.MustCompile("^ws_[0-9a-f]{32}$")
var workspaceOIDPattern = regexp.MustCompile("^([0-9a-f]{40}|[0-9a-f]{64})$")

type workspaceRepo struct {
	RelPath    string `json:"relPath"`
	RemoteURL  string `json:"remoteUrl,omitempty"`
	Branch     string `json:"branch,omitempty"`
	BaseBranch string `json:"baseBranch,omitempty"`
	BaseCommit string `json:"baseCommit,omitempty"`
	Dirty      bool   `json:"dirty"`
}

type workspaceDisk struct {
	ID                string          `json:"id"`
	Name              string          `json:"name"`
	Kind              string          `json:"kind"`
	Path              string          `json:"path"`
	OriginPath        string          `json:"originPath,omitempty"`
	ParentWorkspaceID string          `json:"parentWorkspaceId,omitempty"`
	BaseRef           string          `json:"baseRef,omitempty"`
	BranchName        string          `json:"branchName,omitempty"`
	Repos             []workspaceRepo `json:"repos"`
	HasGit            bool            `json:"hasGit"`
}

type workspaceFailure struct {
	Code    string
	Message string
	Details map[string]any
}

func (e *workspaceFailure) Error() string { return e.Message }

func workspaceCommand(kind string) bool {
	switch kind {
	case "workspace_prepare", "workspace_derive", "workspace_delete", "workspace_diff", "workspace_merge_back":
		return true
	}
	return false
}

func workspaceCommandTimeout(c Command) time.Duration {
	if c.Type == "workspace_prepare" && c.Payload["repoManifest"] != nil {
		if manifest, err := parseRepoManifest(c.Payload["repoManifest"]); err == nil {
			return managedSyncTimeout(len(manifest.Subrepos))
		}
	}
	return 90 * time.Second
}

func (r *Runtime) runWorkspace(c Command) map[string]any {
	ctx, cancel := context.WithTimeout(r.ctx, workspaceCommandTimeout(c))
	defer cancel()
	r.gitMu.Lock()
	defer r.gitMu.Unlock()
	data, err := r.workspaceOperation(ctx, c)
	if err == nil {
		encoded, encodeErr := json.Marshal(data)
		if encodeErr != nil {
			err = encodeErr
		} else if len(encoded) > 640<<10 {
			err = errors.New("workspace result exceeds the wire budget; reduce the number of changed paths")
		} else {
			return map[string]any{"ok": true, "workspaceResult": json.RawMessage(encoded)}
		}
	}
	result := map[string]any{"ok": false, "error": shortText(err.Error(), 2048)}
	var failure *workspaceFailure
	if errors.As(err, &failure) {
		result["workspaceResult"] = map[string]any{"code": failure.Code, "details": failure.Details}
	}
	return result
}

func (r *Runtime) workspaceOperation(ctx context.Context, c Command) (any, error) {
	if err := payloadKeys(c.Payload, "workspace", "createDirectory", "includeUncommitted", "force", "strategy", "includeNonGit", "repoManifest", "gitCredential", "gitCredentials", "gitBootstrapProxy", "rebuild", "workspaceArchiveSessionId"); err != nil {
		return nil, err
	}
	for _, key := range []string{"createDirectory", "includeUncommitted", "force", "includeNonGit", "gitBootstrapProxy", "rebuild"} {
		if value, exists := c.Payload[key]; exists {
			if _, ok := value.(bool); !ok {
				return nil, fmt.Errorf("%s must be boolean", key)
			}
		}
	}
	var w workspaceDisk
	if err := decodeGitValue(c.Payload["workspace"], &w); err != nil || !workspaceIDPattern.MatchString(w.ID) || !filepath.IsAbs(w.Path) || (w.Kind != "main" && w.Kind != "branch") {
		return nil, errors.New("invalid workspace identity, kind or path")
	}
	if err := syncCheckPath(w.Path); err != nil {
		return nil, err
	}
	var archivedFiles map[string]archiveFile
	if value, exists := c.Payload["workspaceArchiveSessionId"]; exists {
		sessionID, ok := value.(string)
		if !ok || !safeID.MatchString(sessionID) || !boolValue(c.Payload, "rebuild") ||
			(c.Type != "workspace_prepare" && c.Type != "workspace_derive") || r.client == nil {
			return nil, errors.New("invalid workspace recovery archive command")
		}
		raw, err := r.client.workspaceArchive(ctx, c.ID)
		if err != nil {
			return nil, err
		}
		archivedFiles, _, err = decodeSessionArchive(raw)
		if err != nil {
			return nil, err
		}
	}
	var materialized workspaceDisk
	var err error
	switch c.Type {
	case "workspace_prepare":
		if w.Kind != "main" {
			return nil, errors.New("workspace_prepare requires a main workspace")
		}
		materialized, err = r.prepareWorkspace(ctx, c, w)
	case "workspace_derive":
		materialized, err = r.deriveWorkspace(ctx, w, boolValue(c.Payload, "includeUncommitted"))
	case "workspace_delete":
		return r.deleteWorkspace(ctx, w, boolValue(c.Payload, "force"))
	case "workspace_merge_back":
		if value, exists := c.Payload["strategy"]; exists {
			if _, ok := value.(string); !ok {
				return nil, errors.New("workspace merge strategy must be a string")
			}
		}
		strategy := stringValue(c.Payload, "strategy")
		if strategy == "" {
			strategy = "ff-only"
		}
		if strategy != "ff-only" && strategy != "merge" {
			return nil, errors.New("invalid workspace merge strategy")
		}
		if err := r.validateWorkspacePair(w); err != nil {
			return nil, err
		}
		return mergeWorkspace(ctx, w, strategy, boolValue(c.Payload, "includeNonGit"), r.cfg.Roots...)
	case "workspace_diff":
		if _, err := AllowedDirectory(r.cfg.Roots, w.Path); err != nil {
			return nil, err
		}
		if w.Kind == "branch" {
			if err := r.validateWorkspacePair(w); err != nil {
				return nil, err
			}
		}
		return diffWorkspace(ctx, w, r.cfg.Roots...)
	default:
		return nil, errors.New("unsupported workspace command")
	}
	if err == nil && archivedFiles != nil {
		dir, pathErr := AllowedDirectory(r.cfg.Roots, materialized.Path)
		if pathErr != nil {
			return nil, pathErr
		}
		err = restoreWorkspaceArchiveFiles(ctx, dir, archivedFiles)
		if err == nil && c.Type == "workspace_prepare" {
			return r.prepareWorkspace(ctx, Command{}, materialized)
		}
	}
	return materialized, err
}

func skipWorkspaceEntry(name string) bool {
	return strings.EqualFold(name, "System Volume Information") || strings.EqualFold(name, "$RECYCLE.BIN") ||
		skipWorkspaceDirectory(name) || strings.HasPrefix(name, ".aib-") || name == ".cache" || name == ".pytest_cache"
}

func scanWorkspaceRepos(ctx context.Context, root string, roots ...string) ([]string, error) {
	result := []string{}
	visited := 0
	var scan func(string, int) error
	scan = func(dir string, depth int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		visited++
		if visited > 20000 || len(result) >= 128 {
			return errors.New("workspace repository scan exceeds capacity")
		}
		git := filepath.Join(dir, ".git")
		if info, err := os.Lstat(git); err == nil {
			if !info.IsDir() && !info.Mode().IsRegular() {
				return errors.New("invalid .git entry")
			}
			if len(roots) > 0 {
				if _, err := probeRepository(roots, dir); err != nil {
					return err
				}
			}
			top, err := runGit(ctx, dir, nil, nil, "rev-parse", "--show-toplevel")
			if err != nil {
				return err
			}
			resolvedTop, err := canonicalDirectory(strings.TrimSpace(top))
			if err != nil {
				return err
			}
			resolvedDir, err := canonicalDirectory(dir)
			if err != nil {
				return err
			}
			if !sameDirectory(resolvedTop, resolvedDir) {
				return errors.New(".git does not describe the workspace directory")
			}
			if depth > 0 && len(result) > 0 {
				super, err := workspaceGit(ctx, dir, "rev-parse", "--show-superproject-working-tree")
				if err != nil {
					return err
				}
				if super != "" {
					return nil // Submodules belong to their superproject.
				}
			}
			rel, err := filepath.Rel(root, dir)
			if err != nil {
				return err
			}
			result = append(result, filepath.ToSlash(rel))
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if depth == 3 {
			return nil
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.IsDir() && !skipWorkspaceEntry(entry.Name()) {
				if err := scan(filepath.Join(dir, entry.Name()), depth+1); err != nil && !errors.Is(err, os.ErrPermission) {
					return err
				}
			}
		}
		return nil
	}
	err := scan(root, 0)
	return result, err
}

func workspaceGit(ctx context.Context, dir string, args ...string) (string, error) {
	out, err := runGit(ctx, dir, nil, nil, args...)
	return strings.TrimRight(out, "\r\n"), err
}

func workspaceRepoPath(root, rel string) string { return filepath.Join(root, filepath.FromSlash(rel)) }

func snapshotWorkspaceRepo(ctx context.Context, root, rel string) (workspaceRepo, error) {
	dir := workspaceRepoPath(root, rel)
	branch, err := workspaceGit(ctx, dir, "rev-parse", "--abbrev-ref", "HEAD")
	if err != nil {
		branch, err = workspaceGit(ctx, dir, "symbolic-ref", "--short", "HEAD")
		if err != nil {
			return workspaceRepo{}, err
		}
	}
	remote, err := workspaceGit(ctx, dir, "config", "--get", "remote.origin.url")
	if err != nil {
		var exit interface{ ExitCode() int }
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return workspaceRepo{}, err
		}
	}
	// Never project filesystem remotes or URL userinfo to API clients.
	if !validGitRemote(remote) || strings.Contains(remote, "://") && strings.Contains(strings.SplitN(remote, "://", 2)[1], "@") || strings.ContainsAny(remote, "?#") {
		remote = ""
	}
	dirty, err := workspaceGit(ctx, dir, "status", "--porcelain=v1", "--untracked-files=normal")
	return workspaceRepo{RelPath: rel, RemoteURL: remote, Branch: branch, Dirty: dirty != ""}, err
}

func (r *Runtime) prepareWorkspace(ctx context.Context, c Command, w workspaceDisk) (workspaceDisk, error) {
	logicalPath := filepath.Clean(w.Path)
	var err error
	if boolValue(c.Payload, "createDirectory") {
		w.Path, err = r.gitDirectory(w.Path)
	} else {
		w.Path, err = AllowedDirectory(r.cfg.Roots, w.Path)
	}
	if err != nil {
		return w, err
	}
	if raw := c.Payload["repoManifest"]; raw != nil {
		entries, err := os.ReadDir(w.Path)
		if err != nil {
			return w, err
		}
		if len(entries) == 0 || boolValue(c.Payload, "rebuild") {
			manifest, err := parseRepoManifest(raw)
			if err != nil {
				return w, err
			}
			creds, err := parseGitCredentials(c.Payload)
			if err != nil {
				return w, err
			}
			auth, err := r.bootstrapGitAuth(c, creds)
			if err != nil {
				return w, err
			}
			defer auth.close()
			if err := r.runManagedRepoManifest(ctx, "", w.Path, manifest, auth, false); err != nil {
				return w, err
			}
		}
	}
	repos, err := scanWorkspaceRepos(ctx, w.Path, r.cfg.Roots...)
	if err != nil {
		return w, err
	}
	w.Repos = make([]workspaceRepo, 0, len(repos))
	for _, rel := range repos {
		repo, err := snapshotWorkspaceRepo(ctx, w.Path, rel)
		if err != nil {
			return w, err
		}
		w.Repos = append(w.Repos, repo)
	}
	w.HasGit = len(w.Repos) > 0
	w.Path = logicalPath
	return w, nil
}

func (r *Runtime) validateWorkspacePair(w workspaceDisk) error {
	if !r.managedBranchWorkspacePath(w) || sameWorkspaceDirectory(w.Path, w.OriginPath) {
		return errors.New("invalid branch workspace lineage")
	}
	for _, dir := range []string{w.Path, w.OriginPath} {
		if err := syncCheckPath(dir); err != nil {
			return err
		}
		if _, err := AllowedDirectory(r.cfg.Roots, dir); err != nil {
			return err
		}
	}
	seen := make(map[string]bool, len(w.Repos))
	for _, repo := range w.Repos {
		if repo.RelPath != "." && !safeArchiveRelative(repo.RelPath) {
			return errors.New("unsafe workspace repository path")
		}
		if seen[repo.RelPath] {
			return errors.New("workspace repository paths are duplicated")
		}
		seen[repo.RelPath] = true
		for _, dir := range []string{w.Path, w.OriginPath} {
			if err := syncCheckPath(workspaceRepoPath(dir, repo.RelPath)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Runtime) managedBranchWorkspacePath(w workspaceDisk) bool {
	if w.Kind != "branch" || !workspaceIDPattern.MatchString(w.ID) || !workspaceIDPattern.MatchString(w.ParentWorkspaceID) || filepath.Base(w.Path) != w.ID {
		return false
	}
	for _, root := range r.cfg.Roots {
		rel, ok := workspaceRelative(root, w.Path)
		if !ok {
			continue
		}
		parts := strings.Split(filepath.ToSlash(rel), "/")
		if len(parts) == 2 && parts[0] == ".aib-workspaces" || len(parts) == 4 && (parts[0] == "projects" || parts[0] == "personal") && parts[2] == "workspaces" {
			return true
		}
		if len(parts) > 2 && parts[len(parts)-2] == ".aib-workspaces" && w.OriginPath != "" &&
			sameWorkspaceDirectory(filepath.Dir(filepath.Dir(filepath.Clean(w.Path))), w.OriginPath) {
			return true
		}
	}
	return false
}

func (r *Runtime) deriveWorkspace(ctx context.Context, w workspaceDisk, include bool) (result workspaceDisk, err error) {
	logicalPath, logicalOrigin := filepath.Clean(w.Path), filepath.Clean(w.OriginPath)
	if !r.managedBranchWorkspacePath(w) || w.BranchName == "" || strings.HasPrefix(w.BranchName, "-") || !filepath.IsAbs(w.OriginPath) {
		return w, errors.New("invalid branch workspace lineage or branch")
	}
	if err := syncCheckPath(w.OriginPath); err != nil {
		return w, err
	}
	origin, err := AllowedDirectory(r.cfg.Roots, w.OriginPath)
	if err != nil {
		return w, err
	}
	w.OriginPath = origin
	if old, err := readWorkspaceBaseline(w.Path); err == nil && old.Workspace.ID == w.ID && sameWorkspaceDirectory(old.Workspace.OriginPath, origin) && old.Workspace.BranchName == w.BranchName {
		old.Workspace.Path, old.Workspace.OriginPath = logicalPath, logicalOrigin
		return old.Workspace, nil
	}
	if _, err := os.Lstat(w.Path); !errors.Is(err, os.ErrNotExist) {
		return w, errors.New("branch workspace target already exists")
	}
	rels, err := scanWorkspaceRepos(ctx, origin, r.cfg.Roots...)
	if err != nil {
		return w, err
	}
	baseRepos := map[string]workspaceRepo{}
	for _, repo := range w.Repos {
		baseRepos[repo.RelPath] = repo
	}
	if len(baseRepos) > 0 && len(rels) != len(baseRepos) {
		return w, errors.New("the reconstructed origin has a different repository layout")
	}
	if len(rels) > 0 {
		if _, err := workspaceGit(ctx, origin, "check-ref-format", "refs/heads/"+w.BranchName); err != nil {
			return w, errors.New("invalid Git branch name")
		}
	}
	parent, err := r.gitDirectory(filepath.Dir(w.Path))
	if err != nil {
		return w, err
	}
	w.Path = filepath.Join(parent, w.ID)
	if rel, inside := workspaceRelative(origin, w.Path); sameDirectory(origin, w.Path) || inside && !strings.Contains("/"+filepath.ToSlash(rel), "/.aib-workspaces/") {
		return w, errors.New("workspace target overlaps its source")
	}
	if err = os.Mkdir(w.Path, 0700); err != nil {
		return w, err
	}
	w.Repos = make([]workspaceRepo, 0, len(rels))
	created := []workspaceRepo{}
	defer func() {
		if err == nil {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		for i := len(created) - 1; i >= 0; i-- {
			repo := created[i]
			source, target := workspaceRepoPath(origin, repo.RelPath), workspaceRepoPath(w.Path, repo.RelPath)
			_, removeErr := workspaceGit(cleanup, source, "worktree", "remove", "--force", target)
			_, branchErr := workspaceGit(cleanup, source, "branch", "-D", "--", w.BranchName)
			err = errors.Join(err, removeErr, branchErr)
		}
		err = errors.Join(err, os.RemoveAll(w.Path))
	}()
	for _, rel := range rels {
		source, target := workspaceRepoPath(origin, rel), workspaceRepoPath(w.Path, rel)
		repo, snapErr := snapshotWorkspaceRepo(ctx, origin, rel)
		if snapErr != nil {
			return w, snapErr
		}
		repo.BaseBranch, repo.Branch = repo.Branch, w.BranchName
		repo.BaseCommit, err = workspaceGit(ctx, source, "rev-parse", "--verify", "HEAD")
		if err != nil {
			return w, err
		}
		if len(baseRepos) > 0 {
			base, ok := baseRepos[rel]
			if !ok || !workspaceOIDPattern.MatchString(base.BaseCommit) {
				return w, errors.New("the saved workspace Git baseline is invalid")
			}
			if _, err := workspaceGit(ctx, source, "cat-file", "-e", base.BaseCommit+"^{commit}"); err != nil {
				return w, fmt.Errorf("the saved Git baseline is unavailable for %s: %w", rel, err)
			}
			repo.BaseCommit, repo.BaseBranch = base.BaseCommit, base.BaseBranch
		}
		if relative, inside := workspaceRelative(source, w.Path); inside {
			if err = r.excludeGitPath(ctx, source, "/"+filepath.ToSlash(filepath.Dir(relative))+"/"); err != nil {
				return w, err
			}
		}
		if err = os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			return w, err
		}
		if _, err = workspaceGit(ctx, source, "worktree", "add", "-b", w.BranchName, target, repo.BaseCommit); err != nil {
			return w, err
		}
		created = append(created, repo)
		if include {
			if err = copyWorkspaceGitChanges(ctx, source, target, nestedWorkspaceRepos(rel, rels)); err != nil {
				return w, err
			}
		}
		dirty, err := workspaceGit(ctx, target, "status", "--porcelain=v1")
		if err != nil {
			return w, err
		}
		repo.Dirty = dirty != ""
		w.Repos = append(w.Repos, repo)
	}
	w.HasGit = len(w.Repos) > 0
	if len(w.Repos) == 1 {
		w.BaseRef = w.Repos[0].BaseBranch + "@" + w.Repos[0].BaseCommit
	} else if len(w.Repos) > 1 {
		w.BaseRef = fmt.Sprintf("%d Git repositories", len(w.Repos))
	}
	files, err := workspaceFilesSnapshot(ctx, origin, rels, w.Path)
	if err != nil {
		return w, err
	}
	if len(rels) > 0 && rels[0] == "." {
		if err = r.excludeGitPath(ctx, w.Path, "/"+workspaceBaselineFile); err != nil {
			return w, err
		}
	}
	if err := writeWorkspaceBaseline(w.Path, workspaceBaseline{Workspace: w, Files: files}); err != nil {
		return w, err
	}
	result = w
	result.Path, result.OriginPath = logicalPath, logicalOrigin
	return result, nil
}

func sameWorkspaceDirectory(left, right string) bool {
	first, err := os.Stat(left)
	if err != nil {
		return false
	}
	second, err := os.Stat(right)
	return err == nil && first.IsDir() && second.IsDir() && os.SameFile(first, second)
}

func workspaceRelative(root, target string) (string, bool) {
	rel, err := filepath.Rel(root, target)
	return rel, err == nil && rel != "." && filepath.IsLocal(rel)
}

func nestedWorkspaceRepos(rel string, repos []string) []string {
	nested := []string{}
	for _, repo := range repos {
		if repo == rel {
			continue
		}
		if rel == "." {
			nested = append(nested, repo)
		} else if path, found := strings.CutPrefix(repo, rel+"/"); found {
			nested = append(nested, path)
		}
	}
	return nested
}

func withinNestedWorkspaceRepo(file string, nested []string) bool {
	file = strings.TrimSuffix(file, "/")
	return slices.ContainsFunc(nested, func(repo string) bool {
		return file == repo || strings.HasPrefix(file, repo+"/")
	})
}

func copyWorkspaceGitChanges(ctx context.Context, source, target string, nested []string) error {
	patch, err := runGit(ctx, source, nil, nil, "diff", "--binary", "HEAD", "--")
	if err != nil {
		return err
	}
	if patch != "" {
		if _, err := runGit(ctx, target, nil, strings.NewReader(patch), "apply", "--binary", "--whitespace=nowarn", "-"); err != nil {
			return err
		}
	}
	out, err := runGit(ctx, source, nil, nil, "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil {
		return err
	}
	for _, name := range strings.Split(out, "\x00") {
		if name == "" || withinNestedWorkspaceRepo(name, nested) {
			continue
		}
		if !safeArchiveRelative(name) {
			return errors.New("unsafe untracked workspace path")
		}
		path := workspaceRepoPath(source, name)
		if err := syncCheckPath(path); err != nil {
			return err
		}
		data, mode, err := readWorkspaceFile(path)
		if err != nil {
			return err
		}
		if err := writeArchiveFile(target, name, archiveFile{data, mode}); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) deleteWorkspace(ctx context.Context, w workspaceDisk, force bool) (any, error) {
	if !r.managedBranchWorkspacePath(w) {
		return nil, errors.New("only managed branch workspaces can be removed")
	}
	if _, err := os.Lstat(w.Path); errors.Is(err, os.ErrNotExist) {
		for _, root := range r.cfg.Roots {
			if _, ok := pathWithin(root, w.Path); ok {
				return map[string]bool{"deleted": true}, nil
			}
		}
		return nil, errors.New("workspace path is outside local roots")
	} else if err != nil {
		return nil, err
	}
	if err := r.validateWorkspacePair(w); err != nil {
		return nil, err
	}
	baseline, err := readWorkspaceBaseline(w.Path)
	if err != nil || baseline.Workspace.ID != w.ID || baseline.Workspace.Kind != "branch" || baseline.Workspace.ParentWorkspaceID != w.ParentWorkspaceID || baseline.Workspace.BranchName != w.BranchName || !sameWorkspaceDirectory(w.Path, baseline.Workspace.Path) || !sameWorkspaceDirectory(w.OriginPath, baseline.Workspace.OriginPath) || !slices.Equal(workspaceRepoRels(w), workspaceRepoRels(baseline.Workspace)) {
		return nil, errors.New("branch workspace ownership manifest is missing or invalid")
	}
	if !force {
		diff, err := diffWorkspace(ctx, w, r.cfg.Roots...)
		if err != nil {
			return nil, err
		}
		rels := make([]string, 0, len(diff.Repos))
		for _, repo := range diff.Repos {
			rels = append(rels, repo.RelPath)
		}
		if !slices.Equal(rels, workspaceRepoRels(w)) {
			return nil, &workspaceFailure{"WORKSPACE_DIRTY", "Workspace Git repository layout has changed. Save local repositories before deleting.", nil}
		}
		for _, repo := range diff.Repos {
			if repo.Dirty {
				return nil, &workspaceFailure{"WORKSPACE_DIRTY", "Commit workspace changes or retry with force.", nil}
			}
		}
		if len(diff.NonGitChanges) > 0 {
			return nil, &workspaceFailure{"WORKSPACE_DIRTY", "Merge or save non-Git changes before deleting, or retry with force.", nil}
		}
	}
	for i := len(w.Repos) - 1; i >= 0; i-- {
		repo := w.Repos[i]
		source, target := workspaceRepoPath(w.OriginPath, repo.RelPath), workspaceRepoPath(w.Path, repo.RelPath)
		if _, err := os.Lstat(target); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return nil, err
		}
		for _, dir := range []string{source, target} {
			if ok, err := probeRepository(r.cfg.Roots, dir); err != nil || !ok {
				return nil, errors.New("branch cleanup requires valid Git metadata in both workspace repositories")
			}
		}
		args := []string{"worktree", "remove"}
		if force {
			args = append(args, "--force")
		}
		if _, err := workspaceGit(ctx, source, append(args, "--", target)...); err != nil {
			return nil, err
		}
	}
	return map[string]bool{"deleted": true}, os.RemoveAll(w.Path)
}

func writeWorkspaceBaseline(path string, b workspaceBaseline) error {
	raw, err := json.Marshal(b)
	if err != nil {
		return err
	}
	return syncAtomic(filepath.Join(path, workspaceBaselineFile), raw)
}

func readWorkspaceBaseline(path string) (b workspaceBaseline, err error) {
	raw, _, err := readWorkspaceFile(filepath.Join(path, workspaceBaselineFile))
	if err != nil {
		return b, err
	}
	err = json.NewDecoder(bytes.NewReader(raw)).Decode(&b)
	return b, err
}
