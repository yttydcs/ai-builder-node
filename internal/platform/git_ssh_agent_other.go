//go:build !unix

package platform

import "errors"

func memoryGitSSH([]string, string) ([]string, func(), error) {
	return nil, nil, errors.New("managed SSH Git bootstrap requires a private Unix agent socket; use HTTPS or a Unix Node")
}
