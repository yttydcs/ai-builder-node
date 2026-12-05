//go:build !windows && !darwin

package platform

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
)

type linuxAccountKeyring struct{}

func newOSKeyring() accountKeyring {
	return linuxAccountKeyring{}
}

func (linuxAccountKeyring) Available() bool {
	if os.Getenv("DBUS_SESSION_BUS_ADDRESS") == "" {
		return false
	}
	_, err := exec.LookPath("secret-tool")
	return err == nil
}

func (linuxAccountKeyring) Get(service, user string) (string, bool, error) {
	cmd := exec.Command("secret-tool", "lookup", "service", service, "username", user)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return "", false, nil
		}
		return "", false, errors.New("cannot read credential from Linux Secret Service")
	}
	if stdout.Len() == 0 {
		return "", false, nil
	}
	return stdout.String(), true, nil
}

func (linuxAccountKeyring) Set(service, user, secret string) error {
	cmd := exec.Command("secret-tool", "store", "--label="+service+":"+user, "service", service, "username", user)
	cmd.Stdin = strings.NewReader(secret)
	if err := cmd.Run(); err != nil {
		return errors.New("cannot write credential to Linux Secret Service")
	}
	return nil
}

func (linuxAccountKeyring) Delete(service, user string) error {
	cmd := exec.Command("secret-tool", "clear", "service", service, "username", user)
	if err := cmd.Run(); err != nil {
		return errors.New("cannot delete credential from Linux Secret Service")
	}
	return nil
}
