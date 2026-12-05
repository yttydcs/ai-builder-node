//go:build !windows

package platform

import (
	"errors"
	"io"
	"os"
	"syscall"
)

func protectPrivateDirectory(path string) error { return os.Chmod(path, 0700) }
func protectPrivateFile(path string) error      { return os.Chmod(path, 0600) }
func lockState(path string) (io.Closer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}
func checkPrivateFile(_ string, info os.FileInfo) error {
	if info.Mode().Perm()&0077 != 0 {
		return errors.New("node state permissions are too broad; restrict to owner read/write (0600)")
	}
	return nil
}
