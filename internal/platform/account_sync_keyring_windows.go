//go:build windows

package platform

import (
	"errors"
	"syscall"
	"unsafe"
)

const (
	winCredTypeGeneric         = 1
	winCredPersistLocalMachine = 2
	winErrNotFound             = syscall.Errno(1168)
)

var (
	advapi32DLL   = syscall.NewLazyDLL("advapi32.dll")
	procCredRead  = advapi32DLL.NewProc("CredReadW")
	procCredWrite = advapi32DLL.NewProc("CredWriteW")
	procCredDel   = advapi32DLL.NewProc("CredDeleteW")
	procCredFree  = advapi32DLL.NewProc("CredFree")
)

type winCredential struct {
	Flags              uint32
	Type               uint32
	TargetName         *uint16
	Comment            *uint16
	LastWritten        syscall.Filetime
	CredentialBlobSize uint32
	CredentialBlob     *byte
	Persist            uint32
	AttributeCount     uint32
	Attributes         uintptr
	TargetAlias        *uint16
	UserName           *uint16
}

type windowsAccountKeyring struct{}

func newOSKeyring() accountKeyring {
	return windowsAccountKeyring{}
}

func (windowsAccountKeyring) Available() bool { return true }

func (windowsAccountKeyring) Get(service, user string) (string, bool, error) {
	target, err := syscall.UTF16PtrFromString(service + ":" + user)
	if err != nil {
		return "", false, errors.New("invalid keyring target name")
	}
	var cred *winCredential
	ret, _, callErr := procCredRead.Call(
		uintptr(unsafe.Pointer(target)),
		uintptr(winCredTypeGeneric),
		0,
		uintptr(unsafe.Pointer(&cred)),
	)
	if ret == 0 {
		if callErr == winErrNotFound {
			return "", false, nil
		}
		return "", false, errors.New("cannot read credential from Windows Credential Manager")
	}
	defer procCredFree.Call(uintptr(unsafe.Pointer(cred)))
	if cred == nil || cred.CredentialBlobSize == 0 || cred.CredentialBlob == nil {
		return "", true, nil
	}
	if cred.CredentialBlobSize > accountPayloadMaxBytes {
		return "", false, errors.New("keyring credential exceeds size limit")
	}
	buf := unsafe.Slice(cred.CredentialBlob, cred.CredentialBlobSize)
	return string(buf), true, nil
}

func (windowsAccountKeyring) Set(service, user, secret string) error {
	target, err := syscall.UTF16PtrFromString(service + ":" + user)
	if err != nil {
		return errors.New("invalid keyring target name")
	}
	userPtr, err := syscall.UTF16PtrFromString(user)
	if err != nil {
		return errors.New("invalid keyring user name")
	}
	blob := []byte(secret)
	if len(blob) > accountPayloadMaxBytes {
		return errors.New("keyring credential exceeds size limit")
	}
	var blobPtr *byte
	if len(blob) > 0 {
		blobPtr = &blob[0]
	}
	cred := winCredential{
		Type:               winCredTypeGeneric,
		TargetName:         target,
		CredentialBlobSize: uint32(len(blob)),
		CredentialBlob:     blobPtr,
		Persist:            winCredPersistLocalMachine,
		UserName:           userPtr,
	}
	ret, _, _ := procCredWrite.Call(uintptr(unsafe.Pointer(&cred)), 0)
	if ret == 0 {
		return errors.New("cannot write credential to Windows Credential Manager")
	}
	return nil
}

func (windowsAccountKeyring) Delete(service, user string) error {
	target, err := syscall.UTF16PtrFromString(service + ":" + user)
	if err != nil {
		return errors.New("invalid keyring target name")
	}
	ret, _, callErr := procCredDel.Call(
		uintptr(unsafe.Pointer(target)),
		uintptr(winCredTypeGeneric),
		0,
	)
	if ret == 0 && callErr != winErrNotFound {
		return errors.New("cannot delete credential from Windows Credential Manager")
	}
	return nil
}
