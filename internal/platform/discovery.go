package platform

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

// Installation discovery only checks bounded executable locations. It never
// runs a CLI, reads provider credentials, or traverses workspace contents.
func resolveExecutable(command string, automatic bool) (string, error) {
	path, err := exec.LookPath(command)
	if err == nil {
		return filepath.Abs(path)
	}
	if !automatic || filepath.Base(command) != command || errors.Is(err, exec.ErrDot) {
		return "", err
	}
	for _, directory := range discoveryDirectories() {
		if path, found := exec.LookPath(filepath.Join(directory, command)); found == nil {
			return filepath.Abs(path)
		}
	}
	return "", err
}

func discoveryDirectories() []string {
	home, _ := os.UserHomeDir()
	directories := []string{}
	add := func(base string, parts ...string) {
		if base != "" {
			directories = append(directories, filepath.Join(append([]string{base}, parts...)...))
		}
	}
	add(home, ".local", "bin")
	add(home, ".bun", "bin")
	add(home, ".cargo", "bin")
	if runtime.GOOS == "windows" {
		add(os.Getenv("APPDATA"), "npm")
		add(os.Getenv("LOCALAPPDATA"), "agy", "bin")
		add(os.Getenv("LOCALAPPDATA"), "Microsoft", "WinGet", "Links")
		add(home, "scoop", "shims")
		add(os.Getenv("NVM_SYMLINK"))
		for _, directory := range versionDirectories(os.Getenv("NVM_HOME")) {
			add(directory)
		}
	} else {
		add(home, ".npm-global", "bin")
		for _, directory := range []string{"/usr/local/bin", "/usr/bin", "/bin"} {
			add(directory)
		}
		nvm := os.Getenv("NVM_DIR")
		if nvm == "" && home != "" {
			nvm = filepath.Join(home, ".nvm")
		}
		if nvm != "" {
			for _, directory := range versionDirectories(filepath.Join(nvm, "versions", "node")) {
				add(directory, "bin")
			}
		}
	}
	seen := map[string]bool{}
	result := make([]string, 0, len(directories))
	for _, directory := range directories {
		key := filepath.Clean(directory)
		if runtime.GOOS == "windows" {
			key = strings.ToLower(key)
		}
		if filepath.IsAbs(directory) && !seen[key] {
			seen[key] = true
			result = append(result, directory)
		}
	}
	return result
}

func versionDirectories(root string) []string {
	if root == "" || !filepath.IsAbs(root) {
		return nil
	}
	directory, err := os.Open(root)
	if err != nil {
		return nil
	}
	defer directory.Close()
	// A fixed-depth, fixed-count scan avoids slow or adversarial installation trees.
	entries, _ := directory.ReadDir(64)
	versions := []string{}
	for _, entry := range entries {
		if entry.IsDir() && len(entry.Name()) < 64 && strings.HasPrefix(entry.Name(), "v") {
			versions = append(versions, filepath.Join(root, entry.Name()))
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(versions)))
	if len(versions) > 32 {
		versions = versions[:32]
	}
	return versions
}

func mergeHarnessProfiles(explicit []HarnessConfig, automatic bool) []HarnessConfig {
	result := append([]HarnessConfig(nil), explicit...)
	if !automatic {
		return result
	}
	seen := map[string]bool{}
	for _, profile := range explicit {
		seen[profile.ID] = true
	}
	for _, profile := range Presets() {
		if !seen[profile.ID] {
			result = append(result, profile)
		}
	}
	return result
}
