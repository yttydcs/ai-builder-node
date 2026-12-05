package platform

import (
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
)

func newHarnessCommand(command string, args []string) (*exec.Cmd, error) {
	path, err := exec.LookPath(command)
	if err != nil {
		return nil, err
	}
	ext := strings.ToLower(filepath.Ext(path))
	if ext != ".cmd" && ext != ".bat" {
		return exec.Command(path, args...), nil
	}
	// cmd shims are local administrator configuration, never remote command strings.
	// Reject expansion/operators rather than pretending shell quoting escapes them.
	parts := append([]string{path}, args...)
	for i, p := range parts {
		if strings.ContainsAny(p, "\x00\r\n\"%!&|<>^") {
			return nil, errors.New("Windows .cmd/.bat executable and arguments cannot contain shell expansion or control characters; configure the native binary or node + JS entrypoint")
		}
		parts[i] = "\"" + p + "\""
	}
	cmd := exec.Command("cmd.exe")
	cmd.SysProcAttr = &syscall.SysProcAttr{CmdLine: `cmd.exe /d /s /c "` + strings.Join(parts, " ") + `"`, HideWindow: true}
	return cmd, nil
}
func configureProcess(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.HideWindow = true
	// Assign the Job before any shim/agent code can create a child outside it.
	// registerOwnedProcess resumes the initial thread after successful assignment.
	cmd.SysProcAttr.CreationFlags |= 0x00000004 // CREATE_SUSPENDED
}
