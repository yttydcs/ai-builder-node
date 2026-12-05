//go:build !windows && !linux && !darwin

package platform

import "errors"

func storageDiskUsage(string) (total, free uint64, err error) {
	return 0, 0, errors.ErrUnsupported
}
