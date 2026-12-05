//go:build linux

package platform

import (
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
)

func boundedSystemFile(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, errors.New("system metric unavailable")
	}
	return data, nil
}

func readCPUModel() (string, error) {
	data, err := boundedSystemFile("/proc/cpuinfo", 2<<20)
	if err != nil {
		return "", err
	}
	for _, key := range []string{"model name", "Hardware", "cpu model"} {
		for _, line := range strings.Split(string(data), "\n") {
			name, value, ok := strings.Cut(line, ":")
			if ok && strings.TrimSpace(name) == key && strings.TrimSpace(value) != "" {
				return strings.TrimSpace(value), nil
			}
		}
	}
	return "", errors.New("CPU model unavailable")
}

func parseSystemMemory(data []byte) (uint64, uint64, error) {
	values := map[string]uint64{}
	for _, line := range strings.Split(string(data), "\n") {
		parts := strings.Fields(line)
		if len(parts) == 0 || parts[0] != "MemTotal:" && parts[0] != "MemAvailable:" {
			continue
		}
		if len(parts) != 3 || parts[2] != "kB" {
			return 0, 0, errors.New("invalid memory metric")
		}
		value, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil || value > uint64(maximumSettingsVersion)/1024 {
			return 0, 0, errors.New("invalid memory metric")
		}
		if _, duplicate := values[parts[0]]; duplicate {
			return 0, 0, errors.New("duplicate memory metric")
		}
		values[parts[0]] = value * 1024
	}
	total, totalOK := values["MemTotal:"]
	available, availableOK := values["MemAvailable:"]
	if !totalOK || !availableOK || total == 0 || available > total {
		return 0, 0, errors.New("memory metric unavailable")
	}
	return total, available, nil
}

func readSystemMemory() (uint64, uint64, error) {
	data, err := boundedSystemFile("/proc/meminfo", 16<<10)
	if err != nil {
		return 0, 0, err
	}
	return parseSystemMemory(data)
}
