package platform

import (
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"unsafe"
)

var (
	privateAdvapi32         = syscall.NewLazyDLL("advapi32.dll")
	privateKernel32         = syscall.NewLazyDLL("kernel32.dll")
	privateConvertSDDL      = privateAdvapi32.NewProc("ConvertStringSecurityDescriptorToSecurityDescriptorW")
	privateGetNamedSecurity = privateAdvapi32.NewProc("GetNamedSecurityInfoW")
	privateSetNamedSecurity = privateAdvapi32.NewProc("SetNamedSecurityInfoW")
	privateGetDACL          = privateAdvapi32.NewProc("GetSecurityDescriptorDacl")
	privateGetControl       = privateAdvapi32.NewProc("GetSecurityDescriptorControl")
	privateGetACLInfo       = privateAdvapi32.NewProc("GetAclInformation")
	privateGetACE           = privateAdvapi32.NewProc("GetAce")
	privateOpenToken        = privateAdvapi32.NewProc("OpenProcessToken")
	privateGetTokenInfo     = privateAdvapi32.NewProc("GetTokenInformation")
	privateSIDToString      = privateAdvapi32.NewProc("ConvertSidToStringSidW")
	privateCurrentProcess   = privateKernel32.NewProc("GetCurrentProcess")
	privateLocalFree        = privateKernel32.NewProc("LocalFree")
	privateOwner            struct {
		once sync.Once
		sid  string
		err  error
	}
)

const (
	privateOwnerInformation         = 0x00000001
	privateDACLInformation          = 0x00000004
	privateProtectedDACLInformation = 0x80000000
	privateDACLProtected            = 0x1000
	privateFileObject               = 1
)

func lockState(path string) (io.Closer, error) {
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil, syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(h), path), nil
}

func privateAPIError(operation string, err error) error {
	if err == nil || err == syscall.Errno(0) {
		return errors.New(operation + " failed")
	}
	return fmt.Errorf("%s: %w", operation, err)
}

// Only new temporary state files are protected here. Existing files are checked
// separately and never have an unsafe ACL silently repaired during loading.
func protectPrivateDirectory(path string) error {
	return setOwnerPrivateDACL(path, "OICI")
}

func protectPrivateFile(path string) error {
	return setOwnerPrivateDACL(path, "")
}

func setOwnerPrivateDACL(path, inherit string) error {
	owner, err := currentPrivateSID()
	if err != nil {
		return err
	}
	var sddl strings.Builder
	sddl.WriteString("D:P")
	seen := map[string]bool{}
	for _, sid := range []string{owner, "S-1-5-18", "S-1-5-32-544"} {
		if !seen[sid] {
			fmt.Fprintf(&sddl, "(A;%s;FA;;;%s)", inherit, sid)
			seen[sid] = true
		}
	}
	return setPrivateDACL(path, sddl.String())
}

func setPrivateDACL(path, sddl string) error {
	text, err := syscall.UTF16PtrFromString(sddl)
	if err != nil {
		return errors.New("encode private node-state ACL")
	}
	var descriptor unsafe.Pointer
	ok, _, callErr := privateConvertSDDL.Call(uintptr(unsafe.Pointer(text)), 1, uintptr(unsafe.Pointer(&descriptor)), 0)
	if ok == 0 || descriptor == nil {
		return privateAPIError("build private node-state security descriptor", callErr)
	}
	defer privateLocalFree.Call(uintptr(descriptor))
	var present, defaulted int32
	var dacl unsafe.Pointer
	ok, _, callErr = privateGetDACL.Call(uintptr(descriptor), uintptr(unsafe.Pointer(&present)), uintptr(unsafe.Pointer(&dacl)), uintptr(unsafe.Pointer(&defaulted)))
	if ok == 0 || present == 0 || dacl == nil {
		return privateAPIError("read private node-state security descriptor DACL", callErr)
	}
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return errors.New("encode private node-state path")
	}
	code, _, _ := privateSetNamedSecurity.Call(uintptr(unsafe.Pointer(name)), privateFileObject, privateDACLInformation|privateProtectedDACLInformation, 0, 0, uintptr(dacl), 0)
	if code != 0 {
		return fmt.Errorf("restrict private node-state ACL: %w", syscall.Errno(code))
	}
	return nil
}

type privateACLSize struct{ Count, BytesInUse, BytesFree uint32 }
type privateACEHeader struct {
	Type, Flags byte
	Size        uint16
}
type privateAllowedACE struct {
	Header   privateACEHeader
	Mask     uint32
	SIDStart uint32
}

func checkPrivateFile(path string, _ os.FileInfo) error {
	current, err := currentPrivateSID()
	if err != nil {
		return err
	}
	allowed := map[string]bool{current: true, "S-1-5-18": true, "S-1-5-32-544": true}
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return errors.New("encode private node-state path")
	}
	var owner, dacl, descriptor unsafe.Pointer
	code, _, _ := privateGetNamedSecurity.Call(uintptr(unsafe.Pointer(name)), privateFileObject, privateOwnerInformation|privateDACLInformation, uintptr(unsafe.Pointer(&owner)), 0, uintptr(unsafe.Pointer(&dacl)), 0, uintptr(unsafe.Pointer(&descriptor)))
	if code != 0 {
		return fmt.Errorf("inspect private node-state ACL: %w", syscall.Errno(code))
	}
	if descriptor == nil {
		return errors.New("private node-state security descriptor is missing")
	}
	defer privateLocalFree.Call(uintptr(descriptor))
	if owner == nil || dacl == nil {
		return errors.New("private node-state owner or restrictive DACL is missing")
	}
	ownerSID, err := privateSIDString(owner)
	if err != nil {
		return err
	}
	if !allowed[ownerSID] {
		return errors.New("private node-state owner is not the current user, SYSTEM or Administrators")
	}
	var control uint16
	var revision uint32
	ok, _, callErr := privateGetControl.Call(uintptr(descriptor), uintptr(unsafe.Pointer(&control)), uintptr(unsafe.Pointer(&revision)))
	if ok == 0 {
		return privateAPIError("inspect private node-state ACL inheritance", callErr)
	}
	if control&privateDACLProtected == 0 {
		return errors.New("private node-state ACL inheritance must be disabled")
	}
	var size privateACLSize
	ok, _, callErr = privateGetACLInfo.Call(uintptr(dacl), uintptr(unsafe.Pointer(&size)), unsafe.Sizeof(size), 2)
	if ok == 0 {
		return privateAPIError("inspect private node-state ACL entries", callErr)
	}
	if size.Count == 0 || size.Count > 4096 {
		return errors.New("private node-state ACL has no usable or too many access entries")
	}
	selfAllowed := false
	for index := uint32(0); index < size.Count; index++ {
		var ace unsafe.Pointer
		ok, _, callErr = privateGetACE.Call(uintptr(dacl), uintptr(index), uintptr(unsafe.Pointer(&ace)))
		if ok == 0 || ace == nil {
			return privateAPIError("inspect private node-state ACL entry", callErr)
		}
		header := (*privateACEHeader)(ace)
		if header.Type == 1 {
			continue
		} // Deny entries cannot broaden access.
		if header.Type != 0 {
			return errors.New("private node-state ACL contains an unsupported access entry")
		}
		if uintptr(header.Size) < unsafe.Offsetof(privateAllowedACE{}.SIDStart)+8 {
			return errors.New("private node-state ACL contains a malformed access entry")
		}
		sid, err := privateSIDString(unsafe.Add(ace, unsafe.Offsetof(privateAllowedACE{}.SIDStart)))
		if err != nil {
			return err
		}
		if !allowed[sid] {
			return errors.New("private node-state ACL grants access to another security principal; restrict it before loading")
		}
		if sid == current && (*privateAllowedACE)(ace).Mask != 0 {
			selfAllowed = true
		}
	}
	if !selfAllowed {
		return errors.New("private node-state ACL is missing access for the current Windows user")
	}
	return nil
}

func currentPrivateSID() (string, error) {
	privateOwner.once.Do(func() { privateOwner.sid, privateOwner.err = readCurrentPrivateSID() })
	return privateOwner.sid, privateOwner.err
}

func readCurrentPrivateSID() (string, error) {
	process, _, _ := privateCurrentProcess.Call()
	var token syscall.Handle
	ok, _, callErr := privateOpenToken.Call(process, 0x0008, uintptr(unsafe.Pointer(&token))) // TOKEN_QUERY
	if ok == 0 {
		return "", privateAPIError("open current Windows token", callErr)
	}
	defer syscall.CloseHandle(token)
	var required uint32
	privateGetTokenInfo.Call(uintptr(token), 1, 0, 0, uintptr(unsafe.Pointer(&required))) // TokenUser
	if required == 0 || required > 65536 {
		return "", errors.New("current Windows user token has an invalid size")
	}
	buffer := make([]byte, required)
	ok, _, callErr = privateGetTokenInfo.Call(uintptr(token), 1, uintptr(unsafe.Pointer(&buffer[0])), uintptr(len(buffer)), uintptr(unsafe.Pointer(&required)))
	if ok == 0 {
		return "", privateAPIError("read current Windows user token", callErr)
	}
	sid := *(*unsafe.Pointer)(unsafe.Pointer(&buffer[0]))
	if sid == nil {
		return "", errors.New("current Windows token has no user SID")
	}
	text, err := privateSIDString(sid)
	runtime.KeepAlive(buffer)
	return text, err
}

func privateSIDString(sid unsafe.Pointer) (string, error) {
	var text *uint16
	ok, _, callErr := privateSIDToString.Call(uintptr(sid), uintptr(unsafe.Pointer(&text)))
	if ok == 0 || text == nil {
		return "", privateAPIError("read private node-state security principal", callErr)
	}
	defer privateLocalFree.Call(uintptr(unsafe.Pointer(text)))
	units := make([]uint16, 0, 64)
	for index := 0; index < 256; index++ {
		unit := *(*uint16)(unsafe.Add(unsafe.Pointer(text), uintptr(index)*2))
		if unit == 0 {
			return syscall.UTF16ToString(units), nil
		}
		units = append(units, unit)
	}
	return "", errors.New("Windows SID text exceeds its safe bound")
}
