package platform

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func storageTestConfig(origin string) Config {
	return Config{ControllerURL: origin, Name: "storage test", Capacity: 1, DisableAutoDiscovery: true}
}

func TestNodeStorageDefaultLayout(t *testing.T) {
	parent, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(parent, "private", "node-state.json")
	r, err := NewRuntime(storageTestConfig("https://controller.test"), state)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.store.Close() })
	data := state + ".data"
	workspace, storage, cache := filepath.Join(data, "workspaces"), filepath.Join(data, "storage"), filepath.Join(data, "cache")
	defaultBase := filepath.Join(storage, "volumes", "default")
	for _, dir := range []string{data, workspace, storage, cache, filepath.Join(storage, "volumes"), defaultBase, filepath.Join(storage, "blobs")} {
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() {
			t.Fatalf("default directory %s: %v", dir, err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0700 {
			t.Fatalf("%s permissions = %o", dir, info.Mode().Perm())
		}
	}
	if !reflect.DeepEqual(r.cfg.Roots, []string{workspace}) {
		t.Fatalf("default workspace roots: %v", r.cfg.Roots)
	}
	if base, err := r.sandbox.ResolveBaseRoot(""); err != nil || base != defaultBase {
		t.Fatalf("default storage base = %q, %v", base, err)
	}
	for _, payload := range []map[string]any{r.machinePayload(), r.heartbeatPayload()} {
		report, ok := payload["storage"].(NodeStorageReport)
		if !ok || payload["nodeStorage"] != true || report.DataRoot != data || report.WorkspaceDir != workspace ||
			report.StorageDir != storage || report.CacheDir != cache || !reflect.DeepEqual(report.AllowedRoots, []string{data, workspace}) {
			t.Fatalf("invalid storage advertisement: %+v", report)
		}
		switch runtime.GOOS {
		case "windows", "linux", "darwin":
			if report.TotalBytes == 0 || report.FreeBytes > report.TotalBytes {
				t.Fatalf("invalid disk telemetry: %+v", report)
			}
		}
	}
}

func TestNodeStorageLayoutValidation(t *testing.T) {
	for name, configure := range map[string]func(*Config, string, string){
		"state in data":      func(c *Config, dir, _ string) { c.DataRoot = dir },
		"state in allowed":   func(c *Config, dir, _ string) { c.AllowedRoots = []string{dir} },
		"state in workspace": func(c *Config, dir, _ string) { c.Roots = []string{dir} },
		"lock overlap":       func(c *Config, _, state string) { c.AllowedRoots = []string{state + ".lock"} },
		"storage outside":    func(c *Config, _, _ string) { c.StorageDir = t.TempDir() },
		"cache outside":      func(c *Config, _, _ string) { c.CacheDir = t.TempDir() },
		"workspace outside": func(c *Config, _, _ string) {
			c.Roots = []string{t.TempDir()}
			c.WorkspaceDir = t.TempDir()
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			state := filepath.Join(dir, "state.json")
			if err := os.Mkdir(state+".lock", 0700); err != nil {
				t.Fatal(err)
			}
			cfg := storageTestConfig("https://controller.test")
			configure(&cfg, dir, state)
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			if _, err := initSandbox(&cfg, state); err == nil {
				t.Fatal("invalid sandbox layout accepted")
			}
		})
	}
	cfg := storageTestConfig("https://controller.test")
	cfg.WorkspaceDir, cfg.StorageDir = t.TempDir(), t.TempDir()
	cfg.AllowedRoots = []string{cfg.StorageDir, cfg.StorageDir}
	s, err := initStorageTestSandbox(t, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.roots) != 3 || !reflect.DeepEqual(cfg.Roots, []string{cfg.WorkspaceDir}) {
		t.Fatalf("effective roots or default workspace incorrect: %v", cfg.Roots)
	}
	for name, set := range map[string]func(*Config){
		"dataRoot":     func(c *Config) { c.DataRoot = "relative" },
		"workspaceDir": func(c *Config) { c.WorkspaceDir = "relative" },
		"storageDir":   func(c *Config) { c.StorageDir = "relative" },
		"cacheDir":     func(c *Config) { c.CacheDir = "relative" },
		"allowedRoots": func(c *Config) { c.AllowedRoots = []string{"relative"} },
		"roots":        func(c *Config) { c.Roots = []string{"relative"} },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := storageTestConfig("https://controller.test")
			set(&cfg)
			if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("validation error = %v", err)
			}
		})
	}
}

func initStorageTestSandbox(t *testing.T, cfg *Config) (*NodeSandbox, error) {
	t.Helper()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	dir, err := canonicalDirectory(t.TempDir())
	if err != nil {
		return nil, err
	}
	return initSandbox(cfg, filepath.Join(dir, "node-state.json"))
}

func TestNodeStorageRejectsEscapes(t *testing.T) {
	cfg := storageTestConfig("https://controller.test")
	s, err := initStorageTestSandbox(t, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	for _, base := range []string{outside, filepath.Join(outside, "missing", "volume"), "../escape", "blobs/../cache", s.statePaths[0], s.statePaths[1]} {
		if _, err := s.ResolveBaseRoot(base); !errors.Is(err, errStoragePathForbidden) {
			t.Fatalf("ResolveBaseRoot(%q) = %v", base, err)
		}
	}
	if _, err := os.Stat(filepath.Join(outside, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("outside directory was created: %v", err)
	}
	if _, err := s.ResolveBaseRoot(filepath.Join(cfg.StorageDir, "missing", "volume")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("absolute base with missing parent = %v", err)
	}
	base, err := s.ResolveBaseRoot(filepath.Join(cfg.StorageDir, "absolute"))
	if err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"../secret", "dir/../other", "dir\\..\\other", "foo\x00bar"} {
		if err := s.MkdirAll(base, rel); !errors.Is(err, errStoragePathForbidden) {
			t.Fatalf("MkdirAll(%q) = %v", rel, err)
		}
	}
	if err := s.Delete(base, "/", true); !errors.Is(err, errStoragePathForbidden) {
		t.Fatalf("delete base root = %v", err)
	}
	if err := os.WriteFile(filepath.Join(outside, "private.txt"), []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "escape")
	if err := os.Symlink(outside, link); err != nil {
		if runtime.GOOS != "windows" {
			t.Fatal(err)
		}
		// Windows junctions exercise the same confinement without symlink privileges.
		if out, err := exec.Command("cmd.exe", "/d", "/c", "mklink", "/J", link, outside).CombinedOutput(); err != nil {
			t.Fatalf("create test junction: %v (%s)", err, out)
		}
	}
	if _, err := s.ResolveBaseRoot(filepath.Join(base, "escape")); !errors.Is(err, errStoragePathForbidden) {
		t.Fatalf("absolute symlink base escape = %v", err)
	}
	if _, err := s.ResolveBaseRoot("absolute/escape"); err == nil || storageErrorCode(err) != "STORAGE_PATH_FORBIDDEN" {
		t.Fatalf("relative symlink base escape = %v", err)
	}
	for name, op := range map[string]func() error{
		"stat":   func() error { _, err := s.Stat(base, "escape/private.txt"); return err },
		"list":   func() error { _, err := s.ReadDir(base, "escape"); return err },
		"mkdir":  func() error { return s.MkdirAll(base, "escape/sub") },
		"delete": func() error { return s.Delete(base, "escape/private.txt", true) },
		"rename": func() error { return s.Rename(base, "escape/private.txt", "copied.txt") },
		"read":   func() error { _, err := s.OpenReadRange(base, "escape/private.txt", 0, -1); return err },
		"write":  func() error { _, err := s.prepareWrite(base, "escape/private.txt", true); return err },
	} {
		t.Run(name, func(t *testing.T) {
			if err := op(); err == nil || storageErrorCode(err) != "STORAGE_PATH_FORBIDDEN" {
				t.Fatalf("operation on escaping path = %v", err)
			}
		})
	}
	if err := s.Delete(base, "escape", true); err != nil {
		t.Fatal(err)
	}
	if contents, err := os.ReadFile(filepath.Join(outside, "private.txt")); err != nil || string(contents) != "outside" {
		t.Fatalf("recursive deletion affected link target: %v", err)
	}
}

func TestNodeStorageAtomicWritesAndRanges(t *testing.T) {
	cfg := storageTestConfig("https://controller.test")
	s, err := initStorageTestSandbox(t, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.prepareWrite("", "file.txt", false)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := s.prepareWrite("", "file.txt", false)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if _, err := first.WriteStreamAtomic(t.Context(), strings.NewReader("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := second.WriteStreamAtomic(t.Context(), strings.NewReader("second")); !errors.Is(err, os.ErrExist) {
		t.Fatalf("concurrent no-overwrite publication = %v", err)
	}
	for _, offset := range []int64{-1, 6} {
		if read, err := s.OpenReadRange("", "file.txt", offset, -1); err == nil {
			read.Close()
			t.Fatalf("accepted invalid offset %d", offset)
		}
	}
	for _, test := range []struct {
		offset, length int64
		want           string
	}{{0, 0, ""}, {5, -1, ""}, {2, -1, "rst"}, {1, 100, "irst"}} {
		read, err := s.OpenReadRange("", "file.txt", test.offset, test.length)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(read)
		read.Close()
		if err != nil || string(data) != test.want {
			t.Fatalf("offset %d length %d: %q, %v", test.offset, test.length, data, err)
		}
	}
	upload, err := s.prepareWrite("", "file.txt", true)
	if err != nil {
		t.Fatal(err)
	}
	defer upload.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := upload.WriteStreamAtomic(ctx, strings.NewReader("canceled")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled publication = %v", err)
	}
	entry, err := s.Stat("", "file.txt")
	if err != nil || entry.Size != 5 {
		t.Fatalf("canceled upload changed target: %+v, %v", entry, err)
	}
}
