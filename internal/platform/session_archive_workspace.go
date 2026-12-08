package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type archiveAdd func(string, []byte, os.FileMode) error

func packArchiveWorkspace(ctx context.Context, cwd string, add archiveAdd, roots ...string) error {
	if err := syncCheckPath(cwd); err != nil {
		return err
	}
	if len(roots) > 0 {
		if _, err := AllowedDirectory(roots, cwd); err != nil {
			return err
		}
	}
	repos, err := scanWorkspaceRepos(ctx, cwd, roots...)
	if err != nil {
		return err
	}
	if len(repos) == 0 {
		// Legacy sessions can start inside a repository rather than at its root.
		if top, err := archiveGit(ctx, cwd, "rev-parse", "--show-toplevel"); err == nil {
			if len(roots) > 0 {
				if ok, err := probeRepository(roots, strings.TrimSpace(string(top))); err != nil || !ok {
					return errors.New("legacy Git archive repository metadata is outside allowed roots or invalid")
				}
			}
			if _, err := archiveGit(ctx, cwd, "rev-parse", "--verify", "HEAD"); err == nil {
				repos = []string{"."}
			}
		}
	}
	var fileBytes int64
	addFile := func(root, name, entry string) error {
		if !safeArchiveRelative(name) {
			return errors.New("unsafe workspace archive path")
		}
		data, mode, err := readWorkspaceFile(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil {
			return err
		}
		fileBytes += int64(len(data))
		if fileBytes > 16<<20 {
			return errors.New("workspace files exceed 16 MiB archive budget")
		}
		return add(entry, data, mode)
	}
	rootGit := len(repos) > 0 && repos[0] == "."
	if rootGit {
		nested := repos[1:]
		if err := packArchiveRepo(ctx, cwd, "workspace/", add, func(root, name, entry string) error {
			if withinNestedWorkspaceRepo(name, nested) {
				return nil
			}
			return addFile(root, name, entry)
		}); err != nil {
			return err
		}
		repos = nested
	}
	if len(repos) > 0 {
		raw, err := json.Marshal(repos)
		if err != nil {
			return err
		}
		if err := add("workspace/repos.json", raw, 0600); err != nil {
			return err
		}
		for i, rel := range repos {
			nested := nestedWorkspaceRepos(rel, repos)
			if err := packArchiveRepo(ctx, workspaceRepoPath(cwd, rel), archiveRepoPrefix(i), add, func(root, name, entry string) error {
				if withinNestedWorkspaceRepo(name, nested) {
					return nil
				}
				return addFile(root, name, entry)
			}); err != nil {
				return fmt.Errorf("archive repository %s: %w", rel, err)
			}
		}
	}
	if rootGit {
		return nil
	}
	return filepath.WalkDir(cwd, func(file string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if file == cwd {
			return nil
		}
		relative, err := filepath.Rel(cwd, file)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		if entry.IsDir() {
			if skipWorkspaceEntry(entry.Name()) || slices.Contains(repos, relative) {
				return filepath.SkipDir
			}
			if _, err := os.Lstat(filepath.Join(file, ".git")); err == nil {
				return errors.New("workspace archive found a Git repository outside the supported scan depth")
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			return nil
		}
		if skipWorkspaceEntry(entry.Name()) && entry.Name() != workspaceBaselineFile {
			return nil
		}
		return addFile(cwd, relative, "workspace/files/"+relative)
	})
}

func archiveRepoPrefix(i int) string { return "workspace/repos/" + strconv.Itoa(i) + "/" }

func packArchiveRepo(ctx context.Context, cwd, prefix string, add archiveAdd, addFile func(string, string, string) error) error {
	head, err := archiveGit(ctx, cwd, "rev-parse", "--verify", "HEAD")
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 128 {
			return err
		}
		// Preserve the contents and index of a valid repository with an unborn branch.
		if _, branchErr := archiveGit(ctx, cwd, "symbolic-ref", "--short", "HEAD"); branchErr != nil {
			return err
		}
		raw, err := archiveGit(ctx, cwd, "ls-files", "--cached", "--others", "--exclude-standard", "-z")
		if err != nil {
			return err
		}
		for _, name := range strings.Split(string(raw), "\x00") {
			if name != "" {
				if err := addFile(cwd, name, prefix+"files/"+name); err != nil {
					return err
				}
			}
		}
		return nil
	}
	branch, err := archiveGit(ctx, cwd, "symbolic-ref", "-q", "--short", "HEAD")
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return err
		}
	}
	bundle, err := createArchiveGitBundle(ctx, cwd, maxArchiveGitBundle)
	if err != nil {
		return err
	}
	if err := add(prefix+"repo.bundle", bundle, 0600); err != nil {
		return err
	}
	meta, err := json.Marshal(workspaceArchiveMeta{HeadCommit: string(bytes.TrimSpace(head)), Branch: strings.TrimSpace(string(branch))})
	if err != nil {
		return err
	}
	if err := add(prefix+"meta.json", meta, 0600); err != nil {
		return err
	}
	patch, err := archiveGit(ctx, cwd, "diff", "--binary", "HEAD")
	if err != nil {
		return err
	}
	if err := add(prefix+"git.patch", patch, 0600); err != nil {
		return err
	}
	raw, err := archiveGit(ctx, cwd, "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil {
		return err
	}
	for _, name := range strings.Split(string(raw), "\x00") {
		if name != "" {
			if err := addFile(cwd, name, prefix+"files/"+name); err != nil {
				return err
			}
		}
	}
	if baseline, err := os.Lstat(filepath.Join(cwd, workspaceBaselineFile)); err == nil && baseline.Mode().IsRegular() && !slices.Contains(strings.Split(string(raw), "\x00"), workspaceBaselineFile) {
		return addFile(cwd, workspaceBaselineFile, prefix+"files/"+workspaceBaselineFile)
	}
	return nil
}

func restoreArchiveWorkspace(ctx context.Context, cwd string, files map[string]archiveFile) error {
	if err := restoreArchiveRepo(ctx, cwd, "workspace/", files); err != nil {
		return err
	}
	var repos []string
	if index, ok := files["workspace/repos.json"]; ok {
		if err := json.Unmarshal(index.data, &repos); err != nil || len(repos) > 128 {
			return errors.New("invalid archived workspace repository index")
		}
	}
	seen := map[string]bool{}
	for i, rel := range repos {
		if !safeArchiveRelative(rel) || seen[rel] {
			return errors.New("invalid or duplicate archived workspace repository path")
		}
		seen[rel] = true
		base := workspaceRepoPath(cwd, rel)
		if err := syncCheckPath(base); err != nil {
			return err
		}
		if err := os.MkdirAll(base, 0700); err != nil {
			return err
		}
		prefix := archiveRepoPrefix(i)
		dotGit := filepath.Join(base, ".git")
		if err := syncCheckPath(dotGit); err != nil {
			return err
		}
		if _, err := os.Lstat(dotGit); errors.Is(err, os.ErrNotExist) {
			if _, err := archiveGit(ctx, base, "init"); err != nil {
				return err
			}
			if _, err := archiveGit(ctx, base, "config", "core.autocrlf", "false"); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		if err := restoreArchiveRepo(ctx, base, prefix, files); err != nil {
			return err
		}
	}
	for name, file := range files {
		if !strings.HasPrefix(name, "workspace/repos/") {
			continue
		}
		group, relative, ok := strings.Cut(strings.TrimPrefix(name, "workspace/repos/"), "/")
		i, err := strconv.Atoi(group)
		if !ok || err != nil || i < 0 || i >= len(repos) || group != strconv.Itoa(i) {
			return errors.New("archive includes an unknown repository group")
		}
		switch relative {
		case "repo.bundle", "meta.json", "git.patch":
		default:
			filePath, ok := strings.CutPrefix(relative, "files/")
			if !ok {
				return errors.New("unknown archived repository entry")
			}
			if err := writeArchiveFile(workspaceRepoPath(cwd, repos[i]), filePath, file); err != nil {
				return err
			}
		}
	}
	return nil
}
