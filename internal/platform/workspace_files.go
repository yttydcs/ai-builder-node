package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

type WorkspaceFileEntry struct {
	Path  string `json:"path"`
	IsDir bool   `json:"isDir"`
}
type WorkspaceFiles struct {
	Cwd       string               `json:"cwd"`
	Files     []WorkspaceFileEntry `json:"files"`
	Truncated bool                 `json:"truncated"`
}

func workspaceFileRank(path, query string) int {
	path = strings.ToLower(path)
	base := path[strings.LastIndex(path, "/")+1:]
	switch {
	case base == query:
		return 0
	case strings.HasPrefix(base, query):
		return 1
	case strings.Contains(base, query):
		return 2
	case strings.Contains(path, query):
		return 3
	}
	remaining := []rune(query)
	for _, r := range path {
		if len(remaining) > 0 && r == remaining[0] {
			remaining = remaining[1:]
		}
	}
	if len(remaining) == 0 {
		return 4
	}
	return -1
}

func skipWorkspaceDirectory(name string) bool {
	switch name {
	case ".git", "node_modules", "dist", "build", ".next", "target", "vendor", "__pycache__", ".venv", ".aib-worktrees", "worktrees":
		return true
	}
	return false
}

func (r *Runtime) workspaceFiles(c Command) (WorkspaceFiles, error) {
	result := WorkspaceFiles{Files: []WorkspaceFileEntry{}}
	if err := payloadKeys(c.Payload, "cwd", "scopeCwd", "projectId", "query", "limit"); err != nil {
		return result, err
	}
	for _, key := range []string{"cwd", "scopeCwd", "projectId", "query"} {
		if value, ok := c.Payload[key]; ok {
			if _, ok := value.(string); !ok {
				return result, fmt.Errorf("%s must be a string", key)
			}
		}
	}
	query := strings.ToLower(strings.ReplaceAll(stringValue(c.Payload, "query"), `\`, "/"))
	if !utf8.ValidString(query) || utf8.RuneCountInString(query) > 256 {
		return result, errors.New("query must contain at most 256 UTF-8 characters")
	}
	limit := 1000
	if value, ok := c.Payload["limit"]; ok {
		switch v := value.(type) {
		case int:
			limit = v
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) || v != math.Trunc(v) {
				return result, errors.New("limit must be an integer")
			}
			limit = int(max(-1, min(2501, v)))
		default:
			return result, errors.New("limit must be an integer")
		}
		if limit == 0 {
			limit = 1000
		}
	}
	limit = max(1, min(2500, limit))
	roots := r.cfg.Roots
	if stringValue(c.Payload, "projectId") != "" && stringValue(c.Payload, "scopeCwd") == "" {
		return result, errors.New("project file queries require scopeCwd")
	}
	if scope := stringValue(c.Payload, "scopeCwd"); scope != "" {
		canonical, err := AllowedDirectory(roots, scope)
		if err != nil {
			return result, err
		}
		roots = []string{canonical}
	}
	cwd, err := AllowedDirectory(roots, stringValue(c.Payload, "cwd"))
	if err != nil {
		return result, err
	}
	result.Cwd = cwd
	ctx, cancel := context.WithTimeout(r.ctx, 3*time.Second)
	defer cancel()
	entries := map[string]bool{}
	add := func(path string, isDir bool) {
		if !validRelativeFileReference(path) {
			return
		}
		entries[path] = isDir
		for parent := filepath.ToSlash(filepath.Dir(filepath.FromSlash(path))); parent != "."; parent = filepath.ToSlash(filepath.Dir(filepath.FromSlash(parent))) {
			entries[parent] = true
		}
	}
	// Git can report many sibling files. Resolve each containing directory once
	// while still inspecting the final entry without following links.
	checkedDirectory := map[string]bool{cwd: true}
	withinWorkspace := func(dir string) bool {
		if contained, checked := checkedDirectory[dir]; checked {
			return contained
		}
		contained := probePath([]string{cwd}, dir)
		checkedDirectory[dir] = contained
		return contained
	}
	listGit := func(dir string) (bool, error) {
		isGit, err := probeRepository(roots, dir)
		if err != nil || !isGit {
			return isGit, err
		}
		files, err := probeGit(ctx, dir, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
		if err != nil {
			return false, err
		}
		for _, rel := range strings.Split(files, "\x00") {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			rel = strings.TrimSuffix(rel, "/")
			if !validRelativeFileReference(rel) {
				continue
			}
			path := filepath.Join(dir, filepath.FromSlash(rel))
			info, err := os.Lstat(path)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return false, err
			}
			if info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 || !withinWorkspace(filepath.Dir(path)) || info.IsDir() && !withinWorkspace(path) {
				continue
			}
			fullRel, err := filepath.Rel(cwd, path)
			if err != nil {
				return false, err
			}
			add(filepath.ToSlash(fullRel), info.IsDir())
		}
		return true, nil
	}
	rootGit, err := listGit(cwd)
	if err != nil {
		return result, err
	}
	visited := 0
	err = filepath.WalkDir(cwd, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		visited++
		if visited > 10000 {
			result.Truncated = true
			return fs.SkipAll
		}
		if path == cwd {
			return nil
		}
		rel, err := filepath.Rel(cwd, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if entry.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if entry.IsDir() {
			if skipWorkspaceDirectory(entry.Name()) {
				return fs.SkipDir
			}
			if !probePath([]string{cwd}, path) {
				return fs.SkipDir
			}
			if rootGit && strings.Count(rel, "/") > 1 {
				return fs.SkipDir
			}
			isGit, err := listGit(path)
			if err != nil {
				return err
			}
			if isGit {
				add(rel, true)
				return fs.SkipDir
			}
			if !rootGit {
				add(rel, true)
			}
		} else if !rootGit && entry.Type().IsRegular() {
			add(rel, false)
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	type rankedEntry struct {
		entry               WorkspaceFileEntry
		rank, depth, length int
	}
	ranked := make([]rankedEntry, 0, len(entries))
	for path, isDir := range entries {
		rank := 0
		if query != "" {
			rank = workspaceFileRank(path, query)
		}
		if rank >= 0 {
			ranked = append(ranked, rankedEntry{WorkspaceFileEntry{Path: path, IsDir: isDir}, rank, strings.Count(path, "/"), utf8.RuneCountInString(path)})
		}
	}
	sort.Slice(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		if query != "" {
			if a.rank != b.rank {
				return a.rank < b.rank
			}
			if a.length != b.length {
				return a.length < b.length
			}
		} else if a.depth != b.depth {
			return a.depth < b.depth
		}
		return a.entry.Path < b.entry.Path
	})
	if len(ranked) > limit {
		result.Truncated = true
		ranked = ranked[:limit]
	}
	for _, item := range ranked {
		result.Files = append(result.Files, item.entry)
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return result, err
	}
	if len(raw) > 768<<10 {
		return result, errors.New("workspace file results exceed 768 KiB; use a narrower query or lower limit")
	}
	return result, nil
}
