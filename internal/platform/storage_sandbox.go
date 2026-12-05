package platform

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

var errStoragePathForbidden = errors.New("storage path is outside the permitted directory")

const storageUploadPrefix = ".aib-upload-"

type storageRoot struct {
	path string
	info os.FileInfo
}

type NodeSandbox struct {
	storageDir string
	roots      []storageRoot
	statePaths []string
}

func initSandbox(cfg *Config, statePath string) (*NodeSandbox, error) {
	s := &NodeSandbox{statePaths: []string{statePath, statePath + ".lock"}}
	for _, name := range s.statePaths {
		resolved, err := evalNodeSymlinks(name)
		if err == nil {
			s.statePaths = append(s.statePaths, resolved)
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("resolve private Node file: %w", err)
		}
	}
	if cfg.DataRoot == "" {
		cfg.DataRoot = statePath + ".data"
	}
	// Check existing whitelist entries before creating the default layout.
	for _, dir := range slices.Concat([]string{cfg.DataRoot}, cfg.AllowedRoots, cfg.Roots) {
		if s.touchesState(dir) {
			return nil, errors.New("node state and lock must remain outside storage and Harness workspace roots")
		}
	}
	if err := os.MkdirAll(cfg.DataRoot, 0700); err != nil {
		return nil, fmt.Errorf("create dataRoot: %w", err)
	}
	dataRoot, err := canonicalDirectory(cfg.DataRoot)
	if err != nil {
		return nil, fmt.Errorf("resolve dataRoot: %w", err)
	}
	cfg.DataRoot = dataRoot
	for _, dir := range slices.Concat([]string{cfg.DataRoot}, cfg.AllowedRoots, cfg.Roots) {
		if err := s.addRoot(dir); err != nil {
			return nil, err
		}
	}
	layout := []struct {
		field string
		path  *string
		leaf  string
	}{{"workspaceDir", &cfg.WorkspaceDir, "workspaces"}, {"storageDir", &cfg.StorageDir, "storage"}, {"cacheDir", &cfg.CacheDir, "cache"}}
	for _, dir := range layout {
		if *dir.path == "" {
			*dir.path, err = s.resolveUnder(dataRoot, dir.leaf, true)
			if err != nil {
				return nil, fmt.Errorf("initialize %s: %w", dir.field, err)
			}
		}
	}
	if len(cfg.Roots) == 0 {
		cfg.Roots = []string{cfg.WorkspaceDir}
		if err := s.addRoot(cfg.WorkspaceDir); err != nil {
			return nil, err
		}
	}
	for _, dir := range layout {
		if _, _, err := s.allowedRoot(*dir.path); err != nil {
			return nil, fmt.Errorf("%s: %w", dir.field, err)
		}
	}
	s.storageDir = cfg.StorageDir
	for _, leaf := range []string{"volumes/default", "blobs"} {
		if _, err := s.ResolveBaseRoot(leaf); err != nil {
			return nil, fmt.Errorf("initialize storage %s: %w", leaf, err)
		}
	}
	return s, nil
}

func pathWithin(root, name string) (string, bool) {
	rel, err := filepath.Rel(root, name)
	return rel, err == nil && filepath.IsLocal(rel)
}

func (s *NodeSandbox) touchesState(name string) bool {
	for _, state := range s.statePaths {
		if _, ok := pathWithin(name, state); ok {
			return true
		}
		if _, ok := pathWithin(state, name); ok {
			return true
		}
	}
	return false
}

func (s *NodeSandbox) sameAsState(info os.FileInfo) bool {
	if info == nil {
		return false
	}
	for _, state := range s.statePaths {
		if st, err := os.Stat(state); err == nil && os.SameFile(info, st) {
			return true
		}
	}
	return false
}

func (s *NodeSandbox) addRoot(dir string) error {
	if s.touchesState(dir) {
		return errors.New("node state and lock must remain outside storage and Harness workspace roots")
	}
	for _, root := range s.roots {
		if rel, ok := pathWithin(root.path, dir); ok && rel == "." {
			return nil
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open permitted storage root: %w", err)
	}
	defer root.Close()
	info, err := root.Stat(".")
	if err != nil {
		return fmt.Errorf("stat permitted storage root: %w", err)
	}
	s.roots = append(s.roots, storageRoot{path: dir, info: info})
	return nil
}

func (s *NodeSandbox) allowedRoot(name string) (storageRoot, string, error) {
	if !s.touchesState(name) {
		for _, root := range s.roots {
			if rel, ok := pathWithin(root.path, name); ok {
				return root, rel, nil
			}
		}
	}
	return storageRoot{}, "", errStoragePathForbidden
}

func openStorageAnchor(anchor storageRoot) (*os.Root, error) {
	root, err := os.OpenRoot(anchor.path)
	if err != nil {
		return nil, err
	}
	info, err := root.Stat(".")
	if err != nil || !os.SameFile(info, anchor.info) {
		root.Close()
		if err != nil {
			return nil, err
		}
		return nil, errStoragePathForbidden
	}
	return root, nil
}

// Verify the opened base against the same path traversed from a trusted
// whitelist handle, so replacing a base component with a symlink cannot widen it.
func (s *NodeSandbox) openResolvedBase(base string) (*os.Root, error) {
	anchor, rel, err := s.allowedRoot(base)
	if err != nil {
		return nil, err
	}
	guard, err := openStorageAnchor(anchor)
	if err != nil {
		return nil, err
	}
	if rel == "." {
		return guard, nil
	}
	defer guard.Close()
	root, err := os.OpenRoot(base)
	if err != nil {
		return nil, err
	}
	info, err := root.Stat(".")
	if err == nil {
		var expected os.FileInfo
		expected, err = guard.Stat(rel)
		if err == nil && !os.SameFile(info, expected) {
			err = errStoragePathForbidden
		}
	}
	if err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

func (s *NodeSandbox) resolveUnder(parent, rel string, recursive bool) (string, error) {
	root, err := s.openResolvedBase(parent)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if recursive {
		err = mkdirStoragePath(root, rel)
	} else {
		err = root.Mkdir(rel, 0700)
	}
	if err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	resolved, err := canonicalDirectory(filepath.Join(parent, rel))
	if err != nil {
		return "", err
	}
	if _, ok := pathWithin(parent, resolved); !ok {
		return "", errStoragePathForbidden
	}
	return resolved, nil
}

func (s *NodeSandbox) ResolveBaseRoot(basePath string) (string, error) {
	if basePath == "" {
		basePath = "volumes/default"
	}
	if !filepath.IsAbs(basePath) {
		if strings.HasPrefix(basePath, "/") {
			return "", errStoragePathForbidden
		}
		rel, err := storageRelativePath(basePath)
		if err != nil {
			return "", err
		}
		return s.resolveUnder(s.storageDir, rel, true)
	}
	if strings.ContainsRune(basePath, 0) || slices.Contains(strings.Split(filepath.ToSlash(basePath), "/"), "..") || s.touchesState(basePath) {
		return "", errStoragePathForbidden
	}
	basePath = filepath.Clean(basePath)
	for candidate := basePath; ; candidate = filepath.Dir(candidate) {
		resolved, err := evalNodeSymlinks(candidate)
		if errors.Is(err, os.ErrNotExist) && filepath.Dir(candidate) != candidate {
			continue
		}
		if err != nil {
			if _, _, allowErr := s.allowedRoot(candidate); allowErr != nil {
				return "", allowErr
			}
			return "", err
		}
		if _, _, err := s.allowedRoot(resolved); err != nil {
			return "", err
		}
		switch candidate {
		case basePath:
			return canonicalDirectory(resolved)
		case filepath.Dir(basePath):
			leaf, err := storageRelativePath(filepath.Base(basePath))
			if err != nil {
				return "", err
			}
			return s.resolveUnder(resolved, leaf, false)
		default:
			return "", fmt.Errorf("storage base parent does not exist: %w", os.ErrNotExist)
		}
	}
}

func storageRelativePath(name string) (string, error) {
	if strings.ContainsAny(name, "\\\x00") {
		return "", errStoragePathForbidden
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == ".." || isStorageTemp(part) {
			return "", errStoragePathForbidden
		}
	}
	local, err := filepath.Localize(path.Clean(strings.TrimLeft(name, "/")))
	if err != nil {
		return "", errStoragePathForbidden
	}
	return local, nil
}

func isStorageTemp(name string) bool {
	return len(name) >= len(storageUploadPrefix) && strings.EqualFold(name[:len(storageUploadPrefix)], storageUploadPrefix)
}

func (s *NodeSandbox) open(base, rel string) (*os.Root, string, error) {
	name, err := storageRelativePath(rel)
	if err != nil {
		return nil, "", err
	}
	resolved, err := s.ResolveBaseRoot(base)
	if err != nil {
		return nil, "", err
	}
	root, err := s.openResolvedBase(resolved)
	return root, name, err
}

type StorageRawEntry struct {
	Name        string `json:"name"`
	IsDir       bool   `json:"isDir"`
	Size        int64  `json:"size"`
	MtimeUnixMS int64  `json:"mtimeUnixMs"`
	ETag        string `json:"etag"`
}

func storageEntry(name string, info os.FileInfo) StorageRawEntry {
	return StorageRawEntry{
		Name: name, IsDir: info.IsDir(), Size: info.Size(), MtimeUnixMS: info.ModTime().UnixMilli(),
		ETag: fmt.Sprintf("\"%x-%x\"", info.Size(), info.ModTime().UnixNano()),
	}
}

func (s *NodeSandbox) Stat(base, rel string) (StorageRawEntry, error) {
	root, name, err := s.open(base, rel)
	if err != nil {
		return StorageRawEntry{}, err
	}
	defer root.Close()
	info, err := root.Stat(name)
	if err != nil {
		return StorageRawEntry{}, err
	}
	if s.sameAsState(info) {
		return StorageRawEntry{}, errStoragePathForbidden
	}
	return storageEntry(info.Name(), info), nil
}

func (s *NodeSandbox) ReadDir(base, rel string) ([]StorageRawEntry, error) {
	root, name, err := s.open(base, rel)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := root.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	file, err := dir.Open(".")
	if err != nil {
		return nil, err
	}
	defer file.Close()
	names, err := file.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	entries := make([]StorageRawEntry, 0, len(names))
	for _, name := range names {
		if isStorageTemp(name) {
			continue
		}
		info, err := dir.Lstat(name)
		if errors.Is(err, os.ErrNotExist) {
			continue // The entry was removed after reading the directory.
		}
		if err != nil {
			return nil, err
		}
		entries = append(entries, storageEntry(name, info))
	}
	slices.SortFunc(entries, func(a, b StorageRawEntry) int {
		if a.IsDir != b.IsDir {
			if a.IsDir {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	return entries, nil
}

func (s *NodeSandbox) MkdirAll(base, rel string) error {
	root, name, err := s.open(base, rel)
	if err != nil {
		return err
	}
	defer root.Close()
	return mkdirStoragePath(root, name)
}

func mkdirStoragePath(root *os.Root, name string) error {
	err := root.MkdirAll(name, 0700)
	var conflict *os.PathError
	if errors.Is(err, os.ErrExist) && errors.As(err, &conflict) {
		// MkdirAll can report a conflicting link without preserving the
		// confinement error encountered while opening it as a directory.
		if _, statErr := root.Stat(conflict.Path); statErr != nil {
			return statErr
		}
	}
	return err
}

func (s *NodeSandbox) Delete(base, rel string, recursive bool) error {
	root, name, err := s.open(base, rel)
	if err != nil {
		return err
	}
	defer root.Close()
	if name == "." {
		return errStoragePathForbidden
	}
	if recursive {
		return root.RemoveAll(name)
	}
	return root.Remove(name)
}

func (s *NodeSandbox) Rename(base, fromRel, toRel string) error {
	to, err := storageRelativePath(toRel)
	if err != nil {
		return err
	}
	root, from, err := s.open(base, fromRel)
	if err != nil {
		return err
	}
	defer root.Close()
	if from == "." || to == "." {
		return errStoragePathForbidden
	}
	if _, err := root.Lstat(from); err != nil {
		return err
	}
	if err := mkdirStoragePath(root, filepath.Dir(to)); err != nil {
		return err
	}
	return root.Rename(from, to)
}

type storageRead struct {
	*io.SectionReader
	file  *os.File
	root  *os.Root
	entry StorageRawEntry
}

func (r *storageRead) Close() error {
	return errors.Join(r.file.Close(), r.root.Close())
}

func (s *NodeSandbox) OpenReadRange(base, rel string, offset, length int64) (*storageRead, error) {
	root, name, err := s.open(base, rel)
	if err != nil {
		return nil, err
	}
	info, err := root.Stat(name)
	if err != nil || !info.Mode().IsRegular() || s.sameAsState(info) {
		root.Close()
		if err != nil {
			return nil, err
		}
		if s.sameAsState(info) {
			return nil, errStoragePathForbidden
		}
		return nil, errors.New("storage read requires a regular file")
	}
	file, err := root.Open(name)
	if err != nil {
		root.Close()
		return nil, err
	}
	read := &storageRead{file: file, root: root}
	info, err = file.Stat()
	if err != nil || !info.Mode().IsRegular() || offset < 0 || offset > info.Size() {
		read.Close()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("storage read requires a regular file")
		}
		return nil, errors.New("storage read offset is outside the file")
	}
	n := info.Size() - offset
	if length >= 0 {
		n = min(n, length)
	}
	read.SectionReader = io.NewSectionReader(file, offset, n)
	read.entry = storageEntry(filepath.Base(name), info)
	return read, nil
}

type storageWrite struct {
	root      *os.Root
	file      *os.File
	temp      string
	target    string
	overwrite bool
}

func (s *NodeSandbox) prepareWrite(base, rel string, overwrite bool) (*storageWrite, error) {
	root, name, err := s.open(base, rel)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if name == "." {
		return nil, errStoragePathForbidden
	}
	parent, target := filepath.Dir(name), filepath.Base(name)
	if err := mkdirStoragePath(root, parent); err != nil {
		return nil, err
	}
	dir, err := root.OpenRoot(parent)
	if err != nil {
		return nil, err
	}
	info, err := dir.Lstat(target)
	switch {
	case err == nil && !overwrite:
		err = os.ErrExist
	case err == nil && !info.Mode().IsRegular():
		err = errStoragePathForbidden
	case errors.Is(err, os.ErrNotExist):
		err = nil
	}
	if err != nil {
		dir.Close()
		return nil, err
	}
	temp := storageUploadPrefix + randomID()
	file, err := dir.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		dir.Close()
		return nil, err
	}
	return &storageWrite{root: dir, file: file, temp: temp, target: target, overwrite: overwrite}, nil
}

func (w *storageWrite) Close() error {
	var closeErr, removeErr error
	if w.file != nil {
		closeErr = w.file.Close()
	}
	if w.temp != "" {
		removeErr = w.root.Remove(w.temp)
		if errors.Is(removeErr, os.ErrNotExist) {
			removeErr = nil
		}
	}
	return errors.Join(closeErr, removeErr, w.root.Close())
}

func (w *storageWrite) WriteStreamAtomic(ctx context.Context, body io.Reader) (storageReceipt, error) {
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(w.file, hash), body)
	if err != nil {
		return storageReceipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return storageReceipt{}, err
	}
	if err := w.file.Sync(); err != nil {
		return storageReceipt{}, err
	}
	info, err := w.file.Stat()
	if err != nil {
		return storageReceipt{}, err
	}
	err = w.file.Close()
	w.file = nil
	if err != nil {
		return storageReceipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return storageReceipt{}, err
	}
	if w.overwrite {
		// Root.Rename replaces an existing file on Windows as well as Unix.
		if err := w.root.Rename(w.temp, w.target); err != nil {
			return storageReceipt{}, err
		}
		w.temp = ""
	} else {
		// Publish atomically via hard link when supported; fall back to Lstat+Rename on exFAT/FAT/SMB.
		if err := w.root.Link(w.temp, w.target); err != nil {
			if errors.Is(err, os.ErrExist) {
				return storageReceipt{}, err
			}
			if _, statErr := w.root.Lstat(w.target); statErr == nil {
				return storageReceipt{}, os.ErrExist
			} else if !errors.Is(statErr, os.ErrNotExist) {
				return storageReceipt{}, err
			}
			if renameErr := w.root.Rename(w.temp, w.target); renameErr != nil {
				return storageReceipt{}, renameErr
			}
			w.temp = ""
		}
	}
	return storageReceipt{OK: true, Size: size, SHA256: hex.EncodeToString(hash.Sum(nil)), MtimeUnixMS: info.ModTime().UnixMilli()}, nil
}
