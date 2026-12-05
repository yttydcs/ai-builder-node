package platform

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

var (
	jobKernel32          = syscall.NewLazyDLL("kernel32.dll")
	createJobObject      = jobKernel32.NewProc("CreateJobObjectW")
	setJobInformation    = jobKernel32.NewProc("SetInformationJobObject")
	assignJobProcess     = jobKernel32.NewProc("AssignProcessToJobObject")
	terminateJobObject   = jobKernel32.NewProc("TerminateJobObject")
	queryJobInformation  = jobKernel32.NewProc("QueryInformationJobObject")
	createThreadSnapshot = jobKernel32.NewProc("CreateToolhelp32Snapshot")
	thread32First        = jobKernel32.NewProc("Thread32First")
	thread32Next         = jobKernel32.NewProc("Thread32Next")
	openOwnedThread      = jobKernel32.NewProc("OpenThread")
	resumeOwnedThread    = jobKernel32.NewProc("ResumeThread")
	ownedJobs            = struct {
		sync.Mutex
		handles map[*exec.Cmd]syscall.Handle
	}{handles: map[*exec.Cmd]syscall.Handle{}}
)

func jobAPIError(operation string, err error) error {
	if err == nil || err == syscall.Errno(0) {
		return errors.New(operation + " returned failure")
	}
	return fmt.Errorf("%s: %w", operation, err)
}

// Each owned Harness has a non-inheritable Job handle. Windows closes these
// handles when Node exits, so KILL_ON_JOB_CLOSE also covers abrupt Node exits.
func registerOwnedProcess(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return errors.New("cannot register a process before it starts")
	}
	ownedJobs.Lock()
	defer ownedJobs.Unlock()
	if _, exists := ownedJobs.handles[cmd]; exists {
		return errors.New("owned process already registered")
	}
	raw, _, callErr := createJobObject.Call(0, 0)
	if raw == 0 {
		return jobAPIError("CreateJobObjectW", callErr)
	}
	job := syscall.Handle(raw)
	fail := func(err error) error { return errors.Join(err, syscall.CloseHandle(job), killOwnedMainProcess(cmd)) }
	// The Win32 extended-limit ABI is 144 bytes on 64-bit and 112 on 32-bit.
	// LimitFlags follows two LARGE_INTEGER fields at byte 16 on both ABIs.
	// A zeroed byte buffer avoids Go/Win32 differences in 32-bit int64 alignment.
	var limits [144]byte
	length := uintptr(144)
	if unsafe.Sizeof(uintptr(0)) == 4 {
		length = 112
	}
	binary.LittleEndian.PutUint32(limits[16:20], 0x00002000) // JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	ok, _, callErr := setJobInformation.Call(raw, 9, uintptr(unsafe.Pointer(&limits[0])), length)
	if ok == 0 {
		return fail(jobAPIError("SetInformationJobObject", callErr))
	}
	process, err := syscall.OpenProcess(0x0100|0x0001, false, uint32(cmd.Process.Pid)) // SET_QUOTA | TERMINATE
	if err != nil {
		return fail(fmt.Errorf("open owned process for Job assignment: %w", err))
	}
	ok, _, callErr = assignJobProcess.Call(raw, uintptr(process))
	closeErr := syscall.CloseHandle(process)
	if ok == 0 {
		return fail(errors.Join(jobAPIError("AssignProcessToJobObject", callErr), closeErr))
	}
	if closeErr != nil {
		return fail(fmt.Errorf("close owned process assignment handle: %w", closeErr))
	}
	if err := resumeInitialOwnedThread(uint32(cmd.Process.Pid)); err != nil {
		return fail(err)
	}
	ownedJobs.handles[cmd] = job
	return nil
}

type ownedThreadEntry struct {
	Size          uint32
	Usage         uint32
	ThreadID      uint32
	ProcessID     uint32
	BasePriority  int32
	DeltaPriority int32
	Flags         uint32
}

// Go closes CreateProcess's original thread handle. Toolhelp gives us the
// suspended process's sole initial thread without allowing it to run first.
func resumeInitialOwnedThread(pid uint32) error {
	raw, _, callErr := createThreadSnapshot.Call(0x00000004, 0) // TH32CS_SNAPTHREAD
	if raw == ^uintptr(0) {
		return jobAPIError("CreateToolhelp32Snapshot", callErr)
	}
	snapshot := syscall.Handle(raw)
	defer syscall.CloseHandle(snapshot)
	entry := ownedThreadEntry{}
	entry.Size = uint32(unsafe.Sizeof(entry))
	ok, _, callErr := thread32First.Call(raw, uintptr(unsafe.Pointer(&entry)))
	for ok != 0 {
		if entry.ProcessID == pid {
			handle, _, err := openOwnedThread.Call(0x0002, 0, uintptr(entry.ThreadID)) // THREAD_SUSPEND_RESUME
			if handle == 0 {
				return jobAPIError("OpenThread for owned process", err)
			}
			count, _, resumeErr := resumeOwnedThread.Call(handle)
			closeErr := syscall.CloseHandle(syscall.Handle(handle))
			if uint32(count) == 0xffffffff {
				return errors.Join(jobAPIError("ResumeThread", resumeErr), closeErr)
			}
			if count != 1 {
				return errors.Join(fmt.Errorf("owned initial thread had unexpected suspension count %d", count), closeErr)
			}
			return closeErr
		}
		entry.Size = uint32(unsafe.Sizeof(entry))
		ok, _, callErr = thread32Next.Call(raw, uintptr(unsafe.Pointer(&entry)))
	}
	if callErr != syscall.Errno(18) {
		return jobAPIError("enumerate owned initial thread", callErr)
	}
	return errors.New("suspended owned process had no discoverable initial thread")
}

// Closing the Job after the leader exits also ends descendants that outlive it.
func releaseOwnedProcess(cmd *exec.Cmd) error {
	ownedJobs.Lock()
	job, exists := ownedJobs.handles[cmd]
	if exists {
		delete(ownedJobs.handles, cmd)
	}
	ownedJobs.Unlock()
	if !exists {
		return nil
	}
	if err := syscall.CloseHandle(job); err != nil {
		return fmt.Errorf("release owned process Job: %w", err)
	}
	return nil
}

func killOwnedMainProcess(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	err := cmd.Process.Kill()
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

func killOwnedProcess(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	ownedJobs.Lock()
	job, exists := ownedJobs.handles[cmd]
	if !exists {
		ownedJobs.Unlock()
		return killOwnedMainProcess(cmd)
	}
	ok, _, callErr := terminateJobObject.Call(uintptr(job), 1)
	if ok != 0 {
		ownedJobs.Unlock()
		return nil
	}
	// Closing the last Job handle is a second kernel-level tree termination path.
	delete(ownedJobs.handles, cmd)
	closeErr := syscall.CloseHandle(job)
	ownedJobs.Unlock()
	return errors.Join(jobAPIError("TerminateJobObject", callErr), closeErr, killOwnedMainProcess(cmd))
}

// The leader can exit with children still in the Job. Confirm the Job is empty
// before deleting a script checkout or reporting a terminal run.
func confirmScriptTreeExit(cmd *exec.Cmd) error {
	if err := killOwnedProcess(cmd); err != nil {
		return err
	}
	ownedJobs.Lock()
	job, ok := ownedJobs.handles[cmd]
	ownedJobs.Unlock()
	if !ok {
		return errors.New("Script Job ownership was lost before exit confirmation.")
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var accounting [48]byte
		ok, _, err := queryJobInformation.Call(uintptr(job), 1, uintptr(unsafe.Pointer(&accounting[0])), uintptr(len(accounting)), 0)
		if ok == 0 {
			return jobAPIError("query script Job accounting", err)
		}
		if binary.LittleEndian.Uint32(accounting[40:44]) == 0 {
			return releaseOwnedProcess(cmd)
		}
		if time.Now().After(deadline) {
			return errors.New("Script Job still has active processes.")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
