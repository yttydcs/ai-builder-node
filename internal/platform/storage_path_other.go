//go:build !windows

package platform

import "path/filepath"

func evalNodeSymlinks(name string) (string, error) {
	return filepath.EvalSymlinks(name)
}
