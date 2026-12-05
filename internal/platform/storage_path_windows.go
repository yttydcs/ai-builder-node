package platform

import (
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

func evalNodeSymlinks(name string) (string, error) {
	resolved, err := filepath.EvalSymlinks(name)
	if err != nil {
		return "", err
	}
	// EvalSymlinks can leave directory junctions unresolved on Windows.
	ptr, err := windows.UTF16PtrFromString(resolved)
	if err != nil {
		return "", err
	}
	handle, err := windows.CreateFile(ptr, 0, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return "", &os.PathError{Op: "open for path resolution", Path: name, Err: err}
	}
	defer windows.CloseHandle(handle)
	buf := make([]uint16, windows.MAX_PATH)
	for {
		n, err := windows.GetFinalPathNameByHandle(handle, &buf[0], uint32(len(buf)), 0)
		if err != nil {
			return "", &os.PathError{Op: "resolve final path", Path: name, Err: err}
		}
		if n < uint32(len(buf)) {
			final := windows.UTF16ToString(buf[:n])
			if unc, ok := strings.CutPrefix(final, `\\?\UNC\`); ok {
				return `\\` + unc, nil
			}
			return strings.TrimPrefix(final, `\\?\`), nil
		}
		buf = make([]uint16, n+1)
	}
}
