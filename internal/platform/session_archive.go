package platform

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const maxSessionArchive = 32 << 20
const maxArchiveExtracted = 64 << 20
const maxArchiveGitBundle = 20 << 20

type nativeArchiveMeta struct {
	Version  int    `json:"version"`
	Vendor   string `json:"vendor"`
	NativeID string `json:"nativeId"`
}
type workspaceArchiveMeta struct {
	HeadCommit string `json:"headCommit,omitempty"`
	Branch     string `json:"branch,omitempty"`
}
type archiveFile struct {
	data []byte
	mode os.FileMode
}
type archiveLimitWriter struct{ out *bytes.Buffer }

func (w archiveLimitWriter) Write(p []byte) (int, error) {
	if w.out.Len()+len(p) > maxSessionArchive {
		return 0, errors.New("compressed session archive exceeds 32 MiB")
	}
	return w.out.Write(p)
}
func nativeArchiveRoot(vendor string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	key, base, sub := "", "", "sessions"
	switch vendor {
	case "codex":
		key, base = "CODEX_HOME", filepath.Join(home, ".codex")
	case "pi":
		key, base = "PI_CODING_AGENT_DIR", filepath.Join(home, ".pi", "agent")
	case "claude":
		key, base, sub = "CLAUDE_CONFIG_DIR", filepath.Join(home, ".claude"), "projects"
	default:
		return "", nil
	}
	if value := os.Getenv(key); value != "" {
		base = value
	}
	if !filepath.IsAbs(base) {
		return "", errors.New("native archive directory must be absolute")
	}
	return filepath.Join(base, sub), nil
}
func archiveGitArgs(cwd string, args ...string) []string {
	clean := filepath.Clean(cwd)
	slash := filepath.ToSlash(clean)
	out := []string{"-c", "safe.directory=" + slash}
	if slash != clean {
		out = append(out, "-c", "safe.directory="+clean)
	}
	out = append(out, "-C", clean)
	return append(out, args...)
}
func archiveGit(ctx context.Context, cwd string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", archiveGitArgs(cwd, args...)...)
	var output bytes.Buffer
	cmd.Stdout = archiveLimitWriter{&output}
	var diagnostic bytes.Buffer
	cmd.Stderr = &diagnostic
	if err := cmd.Run(); err != nil {
		if msg := strings.TrimSpace(diagnostic.String()); msg != "" {
			return nil, fmt.Errorf("archive Git %s failed: %w (%s)", args[0], err, msg)
		}
		return nil, fmt.Errorf("archive Git %s failed: %w", args[0], err)
	}
	if output.Len() > maxSessionArchive {
		return nil, errors.New("Git archive data exceeds 32 MiB")
	}
	return output.Bytes(), nil
}
func packSessionArchive(ctx context.Context, cwd, vendor, nativeID string) ([]byte, error) {
	var compressed bytes.Buffer
	gz := gzip.NewWriter(archiveLimitWriter{&compressed})
	tw := tar.NewWriter(gz)
	total, count := int64(0), 0
	add := func(name string, data []byte, mode os.FileMode) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		total += int64(len(data))
		count++
		if total > maxArchiveExtracted || count > 10000 {
			return errors.New("session archive exceeds extracted size/file limits")
		}
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: int64(0600 | mode.Perm()&0111), Size: int64(len(data)), Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		_, err := tw.Write(data)
		return err
	}
	meta, _ := json.Marshal(nativeArchiveMeta{1, vendor, nativeID})
	if err := add("session/meta.json", meta, 0600); err != nil {
		return nil, err
	}
	head, gitErr := archiveGit(ctx, cwd, "rev-parse", "--verify", "HEAD")
	var paths []string
	workspaceBytes := int64(0)
	if gitErr == nil {
		head = bytes.TrimSpace(head)
		branch, branchErr := archiveGit(ctx, cwd, "symbolic-ref", "-q", "--short", "HEAD")
		if branchErr != nil {
			var exit *exec.ExitError
			if !errors.As(branchErr, &exit) || exit.ExitCode() != 1 {
				return nil, branchErr
			}
		}
		bundle, err := createArchiveGitBundle(ctx, cwd, maxArchiveGitBundle)
		if err != nil {
			return nil, err
		}
		if err := add("workspace/repo.bundle", bundle, 0600); err != nil {
			return nil, err
		}
		meta, _ := json.Marshal(workspaceArchiveMeta{HeadCommit: string(head), Branch: strings.TrimSpace(string(branch))})
		if err := add("workspace/meta.json", meta, 0600); err != nil {
			return nil, err
		}
		patch, err := archiveGit(ctx, cwd, "diff", "--binary", "HEAD")
		if err != nil {
			return nil, err
		}
		if err := add("workspace/git.patch", patch, 0600); err != nil {
			return nil, err
		}
		raw, err := archiveGit(ctx, cwd, "ls-files", "--others", "--exclude-standard", "-z")
		if err != nil {
			return nil, err
		}
		for _, name := range strings.Split(string(raw), "\x00") {
			if name != "" {
				paths = append(paths, name)
			}
		}
	} else {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, statErr := os.Lstat(filepath.Join(cwd, ".git")); statErr == nil {
			if _, dirErr := archiveGit(ctx, cwd, "rev-parse", "--git-dir"); dirErr != nil {
				return nil, gitErr
			}
		}
		err := filepath.WalkDir(cwd, func(file string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if entry.IsDir() {
				if file != cwd && skipWorkspaceDirectory(entry.Name()) {
					return filepath.SkipDir
				}
				return nil
			}
			relative, err := filepath.Rel(cwd, file)
			if err != nil {
				return err
			}
			paths = append(paths, relative)
			if len(paths) > 10000 {
				return errors.New("workspace archive has too many files")
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	for _, relative := range paths {
		if !safeArchiveRelative(filepath.ToSlash(relative)) {
			return nil, errors.New("unsafe workspace archive path")
		}
		file := filepath.Join(cwd, relative)
		info, err := os.Lstat(file)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("workspace archive cannot include links or special files")
		}
		workspaceBytes += info.Size()
		if workspaceBytes > 16<<20 {
			return nil, errors.New("workspace files exceed 16 MiB archive budget")
		}
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		if err := add("workspace/files/"+filepath.ToSlash(relative), data, info.Mode()); err != nil {
			return nil, err
		}
	}
	root, err := nativeArchiveRoot(vendor)
	if err != nil {
		return nil, err
	}
	if root != "" && nativeID != "" {
		match := filepath.Base(nativeID)
		nativeCount := 0
		err = filepath.WalkDir(root, func(file string, entry os.DirEntry, err error) error {
			if errors.Is(err, os.ErrNotExist) && file == root {
				return nil
			}
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			nativeCount++
			if nativeCount > 20000 {
				return errors.New("native history scan exceeds file limit")
			}
			if entry.Type()&os.ModeSymlink != 0 {
				return errors.New("native history contains a linked path")
			}
			if entry.IsDir() {
				return nil
			}
			if !strings.Contains(entry.Name(), match) || (filepath.Ext(entry.Name()) != ".jsonl" && filepath.Ext(entry.Name()) != ".json") {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if info.Size() > 32<<20 {
				return errors.New("native session file exceeds 32 MiB")
			}
			data, err := os.ReadFile(file)
			if err != nil {
				return err
			}
			relative, err := filepath.Rel(root, file)
			if err != nil {
				return err
			}
			return add("native/"+filepath.ToSlash(relative), data, info.Mode())
		})
		if err != nil {
			return nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return compressed.Bytes(), nil
}
func safeArchiveRelative(name string) bool {
	return name != "" && len(name) <= 4096 && !strings.ContainsAny(name, "\\:\x00") && !path.IsAbs(name) && path.Clean(name) == name && name != "." && name != ".." && !strings.HasPrefix(name, "../")
}
func decodeSessionArchive(raw []byte) (map[string]archiveFile, nativeArchiveMeta, error) {
	var meta nativeArchiveMeta
	if len(raw) > maxSessionArchive {
		return nil, meta, errors.New("session archive exceeds 32 MiB")
	}
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, meta, err
	}
	defer gz.Close()
	limited := &io.LimitedReader{R: gz, N: 96 << 20}
	tr := tar.NewReader(limited)
	files := map[string]archiveFile{}
	total := int64(0)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, meta, err
		}
		if !safeArchiveRelative(header.Name) || header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeRegA && header.Typeflag != tar.TypeDir {
			return nil, meta, errors.New("archive contains an unsafe path, link or special file")
		}
		if header.Typeflag == tar.TypeDir {
			continue
		}
		if _, exists := files[header.Name]; exists {
			return nil, meta, errors.New("archive contains duplicate file names")
		}
		if len(files) >= 10000 || header.Size < 0 || header.Size > maxArchiveExtracted-total {
			return nil, meta, errors.New("archive exceeds 64 MiB extracted limit")
		}
		total += header.Size
		data, err := io.ReadAll(tr)
		if err != nil {
			return nil, meta, err
		}
		files[header.Name] = archiveFile{data, os.FileMode(header.Mode) & 0777}
	}
	if _, err := io.Copy(io.Discard, limited); err != nil {
		return nil, meta, err
	}
	if limited.N == 0 {
		return nil, meta, errors.New("archive metadata exceeds decompression limit")
	}
	entry, ok := files["session/meta.json"]
	if !ok || json.Unmarshal(entry.data, &meta) != nil || meta.Version != 1 || !boundedArchiveIdentity(meta.NativeID) {
		return nil, meta, errors.New("invalid native session archive metadata")
	}
	for name := range files {
		if name != "session/meta.json" && name != "workspace/meta.json" && name != "workspace/git.patch" && name != "workspace/repo.bundle" && !strings.HasPrefix(name, "workspace/files/") && !strings.HasPrefix(name, "native/") {
			return nil, meta, errors.New("archive has an unknown entry namespace")
		}
	}
	return files, meta, nil
}
func boundedArchiveIdentity(id string) bool { return len(id) <= 4096 && !strings.ContainsRune(id, 0) }

// Existing destination components are inspected, too: a valid tar name must not
// traverse a symlink left in a workspace or native history directory.
func writeArchiveFile(root, relative string, file archiveFile) error {
	if !safeArchiveRelative(relative) {
		return errors.New("invalid archive destination")
	}
	target := filepath.Join(root, filepath.FromSlash(relative))
	for dir := filepath.Dir(target); ; dir = filepath.Dir(dir) {
		info, err := os.Lstat(dir)
		if err == nil && (!info.IsDir() || info.Mode()&os.ModeSymlink != 0) {
			return errors.New("archive destination traverses a linked/non-directory path")
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if dir == root {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return errors.New("archive destination escaped its root")
		}
	}
	if info, err := os.Lstat(target); err == nil && (!info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0) {
		return errors.New("archive destination is not a regular file")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(target), ".archive-*")
	if err != nil {
		return err
	}
	name := temp.Name()
	defer os.Remove(name)
	if err := temp.Chmod(0600 | file.mode&0111); err != nil {
		temp.Close()
		return err
	}
	_, err = temp.Write(file.data)
	closeErr := temp.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return err
	}
	return os.Rename(name, target)
}

var archiveCommit = regexp.MustCompile(`^[a-fA-F0-9]{40}(?:[a-fA-F0-9]{24})?$`)

func restoreSessionArchive(ctx context.Context, raw []byte, cwd, vendor, resume string) (string, error) {
	files, meta, err := decodeSessionArchive(raw)
	if err != nil {
		return "", err
	}
	if meta.Vendor != vendor || resume != "" && meta.NativeID != resume {
		return "", errors.New("archive belongs to a different native session or provider")
	}
	if err := os.MkdirAll(cwd, 0755); err != nil {
		return "", err
	}
	var workspace workspaceArchiveMeta
	if entry, ok := files["workspace/meta.json"]; ok {
		if json.Unmarshal(entry.data, &workspace) != nil || workspace.HeadCommit != "" && !archiveCommit.MatchString(workspace.HeadCommit) {
			return "", errors.New("invalid archived Git commit")
		}
	}
	if bundle, ok := files["workspace/repo.bundle"]; ok {
		if workspace.HeadCommit == "" {
			return "", errors.New("Git bundle requires an archived HEAD commit")
		}
		if err := restoreArchiveGitBundle(ctx, cwd, bundle.data, workspace.HeadCommit); err != nil {
			return "", err
		}
	}
	if workspace.Branch != "" {
		if !boundedArchiveIdentity(workspace.Branch) || strings.HasPrefix(workspace.Branch, "-") {
			return "", errors.New("invalid archived Git branch")
		}
		if _, err := archiveGit(ctx, cwd, "check-ref-format", "refs/heads/"+workspace.Branch); err != nil {
			return "", errors.New("invalid archived Git branch")
		}
	}
	if workspace.HeadCommit != "" {
		if _, err := archiveGit(ctx, cwd, "rev-parse", "--git-dir"); err == nil {
			checkout := []string{"checkout", "--detach", workspace.HeadCommit}
			if workspace.Branch != "" {
				checkout = []string{"checkout", "-B", workspace.Branch, workspace.HeadCommit}
			}
			if _, err := archiveGit(ctx, cwd, checkout...); err != nil {
				return "", err
			}
			if patch, ok := files["workspace/git.patch"]; ok && len(patch.data) > 0 {
				apply := func(options ...string) error {
					args := archiveGitArgs(cwd, append([]string{"apply", "--binary", "--whitespace=nowarn"}, options...)...)
					cmd := exec.CommandContext(ctx, "git", append(args, "-")...)
					cmd.Stdin = bytes.NewReader(patch.data)
					return cmd.Run()
				}
				if err := apply("--check"); err == nil {
					if err := apply(); err != nil {
						return "", fmt.Errorf("restore archived Git patch: %w", err)
					}
				} else if apply("--reverse", "--check") != nil {
					return "", errors.New("archived Git patch conflicts with existing workspace changes")
				}
			}
		} else {
			return "", errors.New("archive contains a Git patch; clone the configured repository before restoring it")
		}
	}
	nativeRoot, err := nativeArchiveRoot(vendor)
	if err != nil {
		return "", err
	}
	restoredResume := resume
	for name, file := range files {
		if strings.HasPrefix(name, "workspace/files/") {
			if err := writeArchiveFile(cwd, strings.TrimPrefix(name, "workspace/files/"), file); err != nil {
				return "", err
			}
		} else if strings.HasPrefix(name, "native/") {
			if nativeRoot == "" {
				return "", errors.New("provider does not support native file archives")
			}
			relative := strings.TrimPrefix(name, "native/")
			if err := writeArchiveFile(nativeRoot, relative, file); err != nil {
				return "", err
			}
			if vendor == "pi" && filepath.Base(relative) == filepath.Base(meta.NativeID) {
				restoredResume = filepath.Join(nativeRoot, filepath.FromSlash(relative))
			}
		}
	}
	return restoredResume, nil
}
func (c *Client) sessionArchive(ctx context.Context, session string, body []byte) ([]byte, error) {
	if !safeID.MatchString(session) {
		return nil, errors.New("invalid session archive identity")
	}
	id, token := c.store.Credentials()
	method := http.MethodGet
	if body != nil {
		method = http.MethodPut
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+"/machines/"+id+"/sessions/"+session+"/archive", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/gzip")
	response, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("session archive transport failed")
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return nil, &ControllerError{Status: response.StatusCode, Code: "SESSION_ARCHIVE_FAILED", Message: "controller rejected the session archive request"}
	}
	limit := maxSessionArchive
	if body != nil {
		limit = 8192
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, int64(limit)+1))
	if err != nil || len(raw) > limit {
		return nil, errors.New("session archive response exceeds limit")
	}
	return raw, nil
}
func (r *Runtime) persistSessionArchive(id string, s *ownedSession) error {
	if !s.persistArchive {
		return nil
	}
	ctx, cancel := context.WithTimeout(r.ctx, 15*time.Second)
	defer cancel()
	raw, err := packSessionArchive(ctx, s.cwd, s.archiveVendor, s.nativeSessionID)
	if err == nil {
		_, err = r.client.sessionArchive(ctx, id, raw)
	}
	return err
}

func (r *Runtime) prepareArchiveDirectory(cwd string) error {
	if !filepath.IsAbs(cwd) {
		return errors.New("archive workspace must be absolute")
	}
	ancestor := cwd
	for {
		if _, err := os.Lstat(ancestor); err == nil {
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		parent := filepath.Dir(ancestor)
		if parent == ancestor {
			return errors.New("archive workspace has no allowed ancestor")
		}
		ancestor = parent
	}
	if _, err := AllowedDirectory(r.cfg.Roots, ancestor); err != nil {
		return err
	}
	if err := os.MkdirAll(cwd, 0755); err != nil {
		return err
	}
	_, err := AllowedDirectory(r.cfg.Roots, cwd)
	return err
}

func (r *Runtime) prepareArchiveWorktree(c Command) error {
	target := stringValue(c.Payload, "cwd")
	if _, err := r.gitDirectory(target); err != nil {
		return err
	}
	if _, err := os.Lstat(filepath.Join(target, ".git")); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	source := stringValue(c.Payload, "archiveWorktreeSource")
	if source == "" {
		return errors.New("archived worktree requires its admitted source directory")
	}
	payload := make(map[string]any, len(c.Payload))
	for key, value := range c.Payload {
		payload[key] = value
	}
	payload["cwd"] = source
	c.Payload = payload
	restored, _, err := r.createWorktree(c)
	if err != nil {
		return err
	}
	if filepath.Clean(restored) != filepath.Clean(target) {
		return errors.New("restored worktree does not match its session directory")
	}
	return nil
}

func createArchiveGitBundle(ctx context.Context, cwd string, budget int64) ([]byte, error) {
	directory, err := os.MkdirTemp("", "aib-session-git-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(directory)
	bundle := filepath.Join(directory, "repo.bundle")
	if _, err := archiveGit(ctx, cwd, "bundle", "create", bundle, "--all", "HEAD"); err != nil {
		return nil, err
	}
	info, err := os.Stat(bundle)
	if err != nil {
		return nil, err
	}
	if info.Size() > budget {
		upstream, err := archiveGit(ctx, cwd, "rev-parse", "--symbolic-full-name", "@{upstream}")
		if err != nil {
			return nil, errors.New("Git bundle exceeds 20 MiB and has no upstream for an incremental archive")
		}
		if err := os.Remove(bundle); err != nil {
			return nil, err
		}
		if _, err := archiveGit(ctx, cwd, "bundle", "create", bundle, strings.TrimSpace(string(upstream))+"..HEAD", "HEAD"); err != nil {
			return nil, err
		}
		info, err = os.Stat(bundle)
		if err != nil {
			return nil, err
		}
	}
	if info.Size() > budget {
		return nil, errors.New("Git bundle exceeds 20 MiB archive budget")
	}
	return os.ReadFile(bundle)
}

func restoreArchiveGitBundle(ctx context.Context, cwd string, raw []byte, head string) error {
	if len(raw) == 0 || len(raw) > maxArchiveGitBundle {
		return errors.New("invalid Git bundle size (maximum 20 MiB)")
	}
	bundle, err := os.CreateTemp("", "aib-session-*.bundle")
	if err != nil {
		return err
	}
	name := bundle.Name()
	defer os.Remove(name)
	if _, err := bundle.Write(raw); err != nil {
		bundle.Close()
		return err
	}
	if err := bundle.Close(); err != nil {
		return err
	}
	if _, err := archiveGit(ctx, cwd, "rev-parse", "--git-dir"); err != nil {
		if _, err := archiveGit(ctx, cwd, "init"); err != nil {
			return err
		}
		_, _ = archiveGit(ctx, cwd, "config", "core.autocrlf", "false")
	}
	if _, err := archiveGit(ctx, cwd, "bundle", "verify", name); err != nil {
		return errors.New("Git archive bundle is invalid or its upstream prerequisite is missing")
	}
	if _, err := archiveGit(ctx, cwd, "fetch", "--no-tags", name, "+refs/heads/*:refs/remotes/aib-archive/*"); err != nil {
		return err
	}
	if _, err := archiveGit(ctx, cwd, "fetch", "--no-tags", name, head); err != nil {
		return err
	}
	return nil
}
