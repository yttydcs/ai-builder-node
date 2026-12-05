//go:build !linux && !windows

package platform

import "errors"

func readCPUModel() (string, error) { return "", errors.New("CPU model unavailable on this OS") }
func readSystemMemory() (uint64, uint64, error) {
	return 0, 0, errors.New("system memory unavailable on this OS")
}
