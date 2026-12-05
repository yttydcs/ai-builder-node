//go:build !windows

package platform

import (
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func newHarnessCommand(command string, args []string) (*exec.Cmd, error) {
	return exec.Command(command, args...), nil
}
func configureProcess(cmd *exec.Cmd)       { cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }
func registerOwnedProcess(*exec.Cmd) error { return nil }
func releaseOwnedProcess(*exec.Cmd) error  { return nil }
func killOwnedProcess(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func confirmScriptTreeExit(cmd *exec.Cmd) error {
	if err := killOwnedProcess(cmd); err != nil {
		return err
	}
	group := cmd.Process.Pid
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := syscall.Kill(-group, 0)
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		if err != nil {
			return err
		}
		// An unreaped zombie remains in the process group but has exited.
		output, err := exec.Command("ps", "-axo", "pgid=,stat=").Output()
		if err != nil {
			return err
		}
		live := false
		for _, line := range strings.Split(string(output), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && fields[0] == strconv.Itoa(group) && !strings.HasPrefix(fields[1], "Z") {
				live = true
				break
			}
		}
		if !live {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("Script process group still has active processes.")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
