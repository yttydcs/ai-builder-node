package platform

import "golang.org/x/sys/windows"

func storageDiskUsage(path string) (total, free uint64, err error) {
	dir, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, 0, err
	}
	err = windows.GetDiskFreeSpaceEx(dir, &free, &total, nil)
	return total, free, err
}
