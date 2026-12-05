//go:build darwin

package platform

import (
	"bytes"
	"errors"
	"os/exec"
	"strings"
)

type darwinAccountKeyring struct{}

func newOSKeyring() accountKeyring {
	return darwinAccountKeyring{}
}

func (darwinAccountKeyring) Available() bool {
	_, err := exec.LookPath("/usr/bin/security")
	return err == nil
}

func (darwinAccountKeyring) Get(service, user string) (string, bool, error) {
	cmd := exec.Command("/usr/bin/security", "find-generic-password", "-s", service, "-a", user, "-w")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if strings.Contains(stderr.String(), "could not be found") || strings.Contains(stderr.String(), "SecKeychainSearchCopyNext") {
			return "", false, nil
		}
		return "", false, errors.New("cannot read credential from macOS Keychain")
	}
	return strings.TrimRight(stdout.String(), "\r\n"), true, nil
}

func (darwinAccountKeyring) Set(service, user, secret string) error {
	// Pass the secret via `security -i` stdin so it never appears in process argv.
	cmd := exec.Command("/usr/bin/security", "-i")
	var script bytes.Buffer
	script.WriteString("add-generic-password -U -s ")
	script.WriteString(securityQuote(service))
	script.WriteString(" -a ")
	script.WriteString(securityQuote(user))
	script.WriteString(" -w ")
	script.WriteString(securityQuote(secret))
	script.WriteByte('\n')
	cmd.Stdin = &script
	if err := cmd.Run(); err != nil {
		return errors.New("cannot write credential to macOS Keychain")
	}
	return nil
}

func (darwinAccountKeyring) Delete(service, user string) error {
	cmd := exec.Command("/usr/bin/security", "delete-generic-password", "-s", service, "-a", user)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if strings.Contains(stderr.String(), "could not be found") {
			return nil
		}
		return errors.New("cannot delete credential from macOS Keychain")
	}
	return nil
}

func securityQuote(value string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == '\\' || c == '"' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	b.WriteByte('"')
	return b.String()
}
