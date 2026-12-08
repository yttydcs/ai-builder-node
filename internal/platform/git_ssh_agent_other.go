//go:build !unix

package platform

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func memoryGitSSH(env []string, secret string) ([]string, func(), error) {
	tmp, err := os.CreateTemp("", "aib-ssh-*")
	if err != nil {
		return nil, nil, err
	}
	keyPath := tmp.Name()
	cleanup := func() { _ = os.Remove(keyPath) }
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		cleanup()
		return nil, nil, err
	}
	if !strings.HasSuffix(secret, "\n") {
		secret += "\n"
	}
	if _, err := tmp.WriteString(secret); err != nil {
		tmp.Close()
		cleanup()
		return nil, nil, err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return nil, nil, err
	}
	quoted := strings.ReplaceAll(filepath.ToSlash(keyPath), `"`, `\"`)
	sshCmd := fmt.Sprintf(`ssh -i "%s" -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=accept-new`, quoted)
	return append(env, "GIT_SSH_COMMAND="+sshCmd), cleanup, nil
}
