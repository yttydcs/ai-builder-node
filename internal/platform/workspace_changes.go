package platform

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

type workspaceFileState struct {
	Hash string      `json:"hash"`
	Mode os.FileMode `json:"mode"`
}

type workspaceBaseline struct {
	Workspace workspaceDisk                 `json:"workspace"`
	Files     map[string]workspaceFileState `json:"files"`
}

type workspaceFileChange struct {
	RelPath string `json:"relPath"`
	Status  string `json:"status"`
}

type workspaceRepoDiff struct {
	workspaceRepo
	Ahead  int    `json:"ahead"`
	Behind int    `json:"behind"`
	Stat   string `json:"stat,omitempty"`
	Diff   string `json:"diff,omitempty"`
}

type workspaceDiff struct {
	ID            string                `json:"workspaceId"`
	Path          string                `json:"path"`
	OriginPath    string                `json:"originPath,omitempty"`
	HasGit        bool                  `json:"hasGit"`
	Clean         bool                  `json:"clean"`
	Repos         []workspaceRepoDiff   `json:"repos"`
	NonGitChanges []workspaceFileChange `json:"nonGitChanges"`
	Truncated     bool                  `json:"truncated,omitempty"`
}

func workspaceFileFingerprint(data []byte, mode os.FileMode) workspaceFileState {
	hash := sha256.Sum256(data)
	return workspaceFileState{Hash: hex.EncodeToString(hash[:]), Mode: mode & 0111}
}

func checkWorkspaceFileState(path string, expected workspaceFileState) error {
	data, mode, err := readWorkspaceFile(path)
	if errors.Is(err, os.ErrNotExist) && expected.Hash == "" {
		return nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err != nil || workspaceFileFingerprint(data, mode) != expected {
		return &workspaceFailure{"ORIGIN_DIRTY", "A non-Git file changed during merge preparation.", nil}
	}
	return nil
}

func readWorkspaceFile(path string) ([]byte, os.FileMode, error) {
	if err := syncCheckPath(path); err != nil {
		return nil, 0, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() || info.Size() > 32<<20 {
		return nil, 0, fmt.Errorf("workspace file is linked, special or larger than 32 MiB: %s", filepath.Base(path))
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil, 0, errors.New("workspace file changed during scan")
	}
	data, err := io.ReadAll(io.LimitReader(f, (32<<20)+1))
	if len(data) > 32<<20 {
		return nil, 0, errors.New("workspace file exceeds 32 MiB")
	}
	return data, info.Mode().Perm(), err
}

func workspaceFilesSnapshot(ctx context.Context, root string, repos []string, copyTo string) (map[string]workspaceFileState, error) {
	files := map[string]workspaceFileState{}
	if slices.Contains(repos, ".") {
		return files, nil
	}
	var total int64
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if path == root {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		skip := skipWorkspaceEntry(entry.Name()) || slices.Contains(repos, relative)
		if entry.IsDir() {
			if skip {
				return filepath.SkipDir
			}
			if _, err := os.Lstat(filepath.Join(path, ".git")); err == nil {
				return errors.New("unrecorded Git repository in non-Git workspace files")
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			return nil
		}
		if skip {
			return nil
		}
		if !safeArchiveRelative(relative) {
			return errors.New("unsafe workspace file path")
		}
		data, mode, err := readWorkspaceFile(path)
		if err != nil {
			return err
		}
		total += int64(len(data))
		if len(files) >= 50000 || total > 1<<30 {
			return errors.New("non-Git workspace exceeds snapshot capacity")
		}
		files[relative] = workspaceFileFingerprint(data, mode)
		if copyTo != "" {
			return writeArchiveFile(copyTo, relative, archiveFile{data, mode})
		}
		return nil
	})
	return files, err
}

func workspaceFileChanges(base, current map[string]workspaceFileState) []workspaceFileChange {
	changes := []workspaceFileChange{}
	for name, old := range base {
		state, ok := current[name]
		if !ok {
			changes = append(changes, workspaceFileChange{name, "deleted"})
		} else if old != state {
			changes = append(changes, workspaceFileChange{name, "modified"})
		}
	}
	for name := range current {
		if _, ok := base[name]; !ok {
			changes = append(changes, workspaceFileChange{name, "added"})
		}
	}
	slices.SortFunc(changes, func(a, b workspaceFileChange) int { return strings.Compare(a.RelPath, b.RelPath) })
	return changes
}

func workspaceRepoRels(w workspaceDisk) []string {
	rels := make([]string, 0, len(w.Repos))
	for _, repo := range w.Repos {
		rels = append(rels, repo.RelPath)
	}
	return rels
}

func diffWorkspace(ctx context.Context, w workspaceDisk, roots ...string) (workspaceDiff, error) {
	result := workspaceDiff{ID: w.ID, Path: w.Path, OriginPath: w.OriginPath, Clean: true, Repos: []workspaceRepoDiff{}, NonGitChanges: []workspaceFileChange{}}
	rels, err := scanWorkspaceRepos(ctx, w.Path, roots...)
	if err != nil {
		return result, err
	}
	result.HasGit = len(rels) > 0
	budget := 384 << 10
	for _, rel := range rels {
		repo, err := snapshotWorkspaceRepo(ctx, w.Path, rel)
		if err != nil {
			return result, err
		}
		dir := workspaceRepoPath(w.Path, rel)
		item := workspaceRepoDiff{workspaceRepo: repo}
		base := "HEAD"
		if index := slices.IndexFunc(w.Repos, func(r workspaceRepo) bool { return r.RelPath == rel }); index >= 0 {
			recorded := w.Repos[index]
			item.BaseBranch, item.BaseCommit = recorded.BaseBranch, recorded.BaseCommit
			if archiveCommit.MatchString(item.BaseCommit) {
				base = item.BaseCommit
			}
			if w.Kind == "branch" && w.OriginPath != "" && base != "HEAD" {
				origin := workspaceRepoPath(w.OriginPath, rel)
				if len(roots) > 0 {
					isGit, err := probeRepository(roots, origin)
					if err != nil {
						return result, err
					}
					if !isGit {
						return result, &workspaceFailure{"ORIGIN_NOT_GIT", "Origin is no longer a Git repository.", map[string]any{"relPath": rel}}
					}
				}
				current, err := workspaceGit(ctx, origin, "rev-parse", "--verify", "HEAD")
				if err != nil {
					return result, err
				}
				counts, err := workspaceGit(ctx, dir, "rev-list", "--left-right", "--count", current+"...HEAD")
				if err != nil {
					return result, err
				}
				fields := strings.Fields(counts)
				if len(fields) != 2 {
					return result, errors.New("invalid Git revision counts")
				}
				item.Behind, err = strconv.Atoi(fields[0])
				if err != nil {
					return result, err
				}
				item.Ahead, err = strconv.Atoi(fields[1])
				if err != nil {
					return result, err
				}
			}
		}
		if _, err := workspaceGit(ctx, dir, "rev-parse", "--verify", "HEAD"); err != nil {
			base = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
		}
		stat := gitDiffBuffer{limit: 1024}
		if err := runGitTo(ctx, dir, nil, nil, &stat, "diff", "--no-ext-diff", "--stat", base, "--"); err != nil {
			return result, err
		}
		item.Stat = shortText(strings.TrimRight(stat.buffer.String(), "\r\n"), stat.limit)
		result.Truncated = result.Truncated || stat.truncated
		untracked, err := runGit(ctx, dir, nil, nil, "ls-files", "--others", "--exclude-standard", "-z")
		if err != nil {
			return result, err
		}
		if budget > 0 {
			buf := gitDiffBuffer{limit: budget}
			if err := runGitTo(ctx, dir, nil, nil, &buf, "diff", "--no-ext-diff", "--binary", base, "--"); err != nil {
				return result, err
			}
			for _, name := range strings.Split(untracked, "\x00") {
				if buf.buffer.Len() == budget && name != "" {
					buf.truncated = true
					break
				}
				if name != "" && safeArchiveRelative(name) {
					appendUntrackedFileDiff(dir, name, &buf)
				}
			}
			item.Diff = shortText(buf.buffer.String(), budget)
			result.Truncated = result.Truncated || buf.truncated || len(item.Diff) < buf.buffer.Len()
			budget -= len(item.Diff)
		} else if item.Stat != "" || untracked != "" {
			result.Truncated = true
		}
		result.Clean = result.Clean && !item.Dirty && item.Ahead == 0
		result.Repos = append(result.Repos, item)
	}
	if w.Kind == "branch" {
		baseline, err := readWorkspaceBaseline(w.Path)
		if err != nil || baseline.Workspace.ID != w.ID {
			return result, errors.New("workspace baseline is missing or invalid")
		}
		files, err := workspaceFilesSnapshot(ctx, w.Path, rels, "")
		if err != nil {
			return result, err
		}
		result.NonGitChanges = workspaceFileChanges(baseline.Files, files)
		result.Clean = result.Clean && len(result.NonGitChanges) == 0
	}
	return result, nil
}

type workspaceMergeRepo struct {
	RelPath  string `json:"relPath"`
	Commit   string `json:"commit"`
	original string
	target   string
}

func mergeWorkspace(ctx context.Context, w workspaceDisk, strategy string, includeFiles bool, roots ...string) (_ any, err error) {
	baseline, err := readWorkspaceBaseline(w.Path)
	if err != nil || baseline.Workspace.ID != w.ID || !sameWorkspaceDirectory(baseline.Workspace.OriginPath, w.OriginPath) {
		return nil, errors.New("workspace baseline is missing or invalid")
	}
	rels, err := scanWorkspaceRepos(ctx, w.OriginPath, roots...)
	if err != nil {
		return nil, err
	}
	sourceRels, err := scanWorkspaceRepos(ctx, w.Path, roots...)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(rels, workspaceRepoRels(w)) || !slices.Equal(rels, sourceRels) {
		return nil, errors.New("workspace Git repository layout has changed")
	}
	repos := make([]workspaceMergeRepo, 0, len(w.Repos))
	for _, repo := range w.Repos {
		origin, target := workspaceRepoPath(w.OriginPath, repo.RelPath), workspaceRepoPath(w.Path, repo.RelPath)
		status, err := workspaceGit(ctx, origin, "status", "--porcelain=v1", "--untracked-files=normal")
		if err != nil {
			return nil, err
		}
		inProgress, err := workspaceGitInProgress(ctx, origin)
		if err != nil {
			return nil, err
		}
		if status != "" || inProgress {
			return nil, &workspaceFailure{"ORIGIN_DIRTY", "Commit or stash changes in the origin workspace before merging.", map[string]any{"relPath": repo.RelPath}}
		}
		if _, err := workspaceGit(ctx, origin, "symbolic-ref", "-q", "HEAD"); err != nil {
			return nil, errors.New("origin workspace must have a checked out branch")
		}
		status, err = workspaceGit(ctx, target, "status", "--porcelain=v1", "--untracked-files=normal")
		if err != nil {
			return nil, err
		}
		inProgress, err = workspaceGitInProgress(ctx, target)
		if err != nil {
			return nil, err
		}
		if status != "" || inProgress {
			return nil, &workspaceFailure{"WORKSPACE_DIRTY", "Commit Git workspace changes before merging.", map[string]any{"relPath": repo.RelPath}}
		}
		old, err := workspaceGit(ctx, origin, "rev-parse", "--verify", "HEAD")
		if err != nil {
			return nil, err
		}
		head, err := workspaceGit(ctx, target, "rev-parse", "--verify", "HEAD")
		if err != nil {
			return nil, err
		}
		repos = append(repos, workspaceMergeRepo{RelPath: repo.RelPath, original: old, target: head})
	}
	targetFiles, err := workspaceFilesSnapshot(ctx, w.Path, rels, "")
	if err != nil {
		return nil, err
	}
	originFiles, err := workspaceFilesSnapshot(ctx, w.OriginPath, rels, "")
	if err != nil {
		return nil, err
	}
	for _, change := range workspaceFileChanges(baseline.Files, originFiles) {
		if !includeFiles || originFiles[change.RelPath] != targetFiles[change.RelPath] {
			return nil, &workspaceFailure{"ORIGIN_DIRTY", "The origin has non-Git changes relative to the fork baseline.", map[string]any{"files": []string{change.RelPath}}}
		}
	}
	changes := workspaceFileChanges(baseline.Files, targetFiles)
	appliedRepos := 0
	appliedFiles := []workspaceFileChange{}
	var backup string
	if includeFiles && len(changes) > 0 {
		backup, err = os.MkdirTemp("", "aib-workspace-merge-*")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(backup)
		for _, change := range changes {
			if !safeArchiveRelative(change.RelPath) {
				return nil, errors.New("unsafe non-Git merge path")
			}
			if _, ok := originFiles[change.RelPath]; !ok {
				continue
			}
			path := workspaceRepoPath(w.OriginPath, change.RelPath)
			data, mode, err := readWorkspaceFile(path)
			if err != nil {
				return nil, err
			}
			if workspaceFileFingerprint(data, mode) != originFiles[change.RelPath] {
				return nil, &workspaceFailure{"ORIGIN_DIRTY", "The origin changed while the merge was being prepared.", map[string]any{"files": []string{change.RelPath}}}
			}
			if err := writeArchiveFile(backup, change.RelPath, archiveFile{data, mode}); err != nil {
				return nil, err
			}
		}
	}
	defer func() {
		if err == nil {
			return
		}
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		for i := len(appliedFiles) - 1; i >= 0; i-- {
			change := appliedFiles[i]
			path := workspaceRepoPath(w.OriginPath, change.RelPath)
			if checkErr := checkWorkspaceFileState(path, targetFiles[change.RelPath]); checkErr != nil {
				err = fmt.Errorf("non-Git merge rollback stopped for %s: %v (merge error: %v)", change.RelPath, checkErr, err)
				continue
			}
			if _, exists := originFiles[change.RelPath]; exists {
				data, mode, readErr := readWorkspaceFile(workspaceRepoPath(backup, change.RelPath))
				if readErr == nil {
					readErr = writeArchiveFile(w.OriginPath, change.RelPath, archiveFile{data, mode})
				}
				err = errors.Join(err, readErr)
			} else {
				err = errors.Join(err, removeWorkspaceFile(path))
			}
		}
		for i := appliedRepos - 1; i >= 0; i-- {
			repo := repos[i]
			origin := workspaceRepoPath(w.OriginPath, repo.RelPath)
			current, headErr := workspaceGit(rollback, origin, "rev-parse", "--verify", "HEAD")
			status, statusErr := workspaceGit(rollback, origin, "status", "--porcelain=v1")
			if headErr != nil || statusErr != nil || repo.Commit == "" || current != repo.Commit || status != "" {
				err = fmt.Errorf("workspace merge rollback stopped because the origin changed in %s", repo.RelPath)
				continue
			}
			if _, resetErr := workspaceGit(rollback, origin, "reset", "--keep", repo.original); resetErr != nil {
				err = fmt.Errorf("workspace merge rollback failed: %w", resetErr)
			}
		}
	}()
	for i, repo := range repos {
		origin := workspaceRepoPath(w.OriginPath, repo.RelPath)
		current, err := workspaceGit(ctx, origin, "rev-parse", "--verify", "HEAD")
		if err != nil {
			return nil, err
		}
		status, err := workspaceGit(ctx, origin, "status", "--porcelain=v1")
		if err != nil {
			return nil, err
		}
		if current != repo.original || status != "" {
			return nil, &workspaceFailure{"ORIGIN_DIRTY", "The origin changed while the merge was being prepared.", map[string]any{"relPath": repo.RelPath}}
		}
		mode := "--ff-only"
		if strategy == "merge" {
			mode = "--ff"
		}
		if mode == "--ff-only" {
			// A branch that is already contained in the origin is also a no-op.
			_, forward := workspaceGit(ctx, origin, "merge-base", "--is-ancestor", repo.original, repo.target)
			_, contained := workspaceGit(ctx, origin, "merge-base", "--is-ancestor", repo.target, repo.original)
			var first, second interface{ ExitCode() int }
			if errors.As(forward, &first) && first.ExitCode() == 1 && errors.As(contained, &second) && second.ExitCode() == 1 {
				return nil, &workspaceFailure{"MERGE_CONFLICT", "The origin and workspace have diverged; a fast-forward is not possible.", map[string]any{"relPath": repo.RelPath, "files": []string{}}}
			}
		}
		if _, mergeErr := workspaceGit(ctx, origin, "merge", mode, "--no-edit", "--no-autostash", "--no-overwrite-ignore", "--", repo.target); mergeErr != nil {
			rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
			names, listErr := runGit(rollback, origin, nil, nil, "diff", "--name-only", "--diff-filter=U", "-z")
			_, merging := workspaceGit(rollback, origin, "rev-parse", "--verify", "MERGE_HEAD")
			if merging == nil {
				if _, abortErr := workspaceGit(rollback, origin, "merge", "--abort"); abortErr != nil {
					cancel()
					return nil, fmt.Errorf("could not abort Git merge: %w", abortErr)
				}
			}
			cancel()
			if listErr != nil {
				return nil, listErr
			}
			files := strings.FieldsFunc(names, func(r rune) bool { return r == 0 })
			if len(files) == 0 {
				return nil, mergeErr
			}
			return nil, &workspaceFailure{"MERGE_CONFLICT", "The requested merge cannot complete cleanly.", map[string]any{"relPath": repo.RelPath, "files": files}}
		}
		appliedRepos = i + 1
		repos[i].Commit, err = workspaceGit(ctx, origin, "rev-parse", "--verify", "HEAD")
		if err != nil {
			return nil, err
		}
	}
	if includeFiles {
		for _, change := range changes {
			if originFiles[change.RelPath] == targetFiles[change.RelPath] {
				continue
			}
			path := workspaceRepoPath(w.OriginPath, change.RelPath)
			if err := checkWorkspaceFileState(path, originFiles[change.RelPath]); err != nil {
				var failure *workspaceFailure
				if errors.As(err, &failure) {
					failure.Details = map[string]any{"files": []string{change.RelPath}}
				}
				return nil, err
			}
			if change.Status == "deleted" {
				if err := removeWorkspaceFile(path); err != nil {
					return nil, err
				}
				appliedFiles = append(appliedFiles, change)
				continue
			}
			target := workspaceRepoPath(w.Path, change.RelPath)
			data, mode, err := readWorkspaceFile(target)
			if err != nil {
				return nil, err
			}
			if workspaceFileFingerprint(data, mode) != targetFiles[change.RelPath] {
				return nil, &workspaceFailure{"WORKSPACE_DIRTY", "A non-Git file changed in the branch workspace during merge preparation.", map[string]any{"files": []string{change.RelPath}}}
			}
			if err := writeArchiveFile(w.OriginPath, change.RelPath, archiveFile{data, mode}); err != nil {
				return nil, err
			}
			appliedFiles = append(appliedFiles, change)
		}
	}
	return map[string]any{"merged": true, "repos": repos, "nonGitApplied": len(appliedFiles)}, nil
}

func workspaceGitInProgress(ctx context.Context, dir string) (bool, error) {
	args := []string{"rev-parse", "--path-format=absolute"}
	for _, name := range []string{"MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply", "sequencer"} {
		args = append(args, "--git-path", name)
	}
	paths, err := workspaceGit(ctx, dir, args...)
	if err != nil {
		return false, err
	}
	for _, path := range strings.Split(paths, "\n") {
		if _, err := os.Lstat(strings.TrimSuffix(path, "\r")); err == nil {
			return true, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	return false, nil
}

func removeWorkspaceFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
