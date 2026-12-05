//go:build windows

package platform

import (
	"errors"
	"syscall"
	"unsafe"
)

func readCPUModel() (string, error) {
	name, _ := syscall.UTF16PtrFromString(`HARDWARE\DESCRIPTION\System\CentralProcessor\0`)
	var key syscall.Handle
	if err := syscall.RegOpenKeyEx(syscall.HKEY_LOCAL_MACHINE, name, 0, syscall.KEY_READ, &key); err != nil {
		return "", err
	}
	defer syscall.RegCloseKey(key)
	valueName, _ := syscall.UTF16PtrFromString("ProcessorNameString")
	var valueType uint32
	value := make([]uint16, 512)
	length := uint32(len(value) * 2)
	if err := syscall.RegQueryValueEx(key, valueName, nil, &valueType, (*byte)(unsafe.Pointer(&value[0])), &length); err != nil {
		return "", err
	}
	if valueType != syscall.REG_SZ || length < 2 || length > uint32(len(value)*2) || length%2 != 0 {
		return "", errors.New("CPU model unavailable")
	}
	return syscall.UTF16ToString(value[:length/2]), nil
}

var globalMemoryStatusEx = syscall.NewLazyDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")

func readSystemMemory() (uint64, uint64, error) {
	var status struct {
		Length                                                                                               uint32
		Load                                                                                                 uint32
		TotalPhys, AvailPhys, TotalPageFile, AvailPageFile, TotalVirtual, AvailVirtual, AvailExtendedVirtual uint64
	}
	status.Length = uint32(unsafe.Sizeof(status))
	ok, _, _ := globalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&status)))
	if ok == 0 {
		return 0, 0, errors.New("system memory unavailable")
	}
	return status.TotalPhys, status.AvailPhys, nil
}
