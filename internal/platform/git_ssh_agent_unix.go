//go:build unix

package platform

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
)

type readOnlyGitAgent struct{ agent.Agent }

var errGitAgentReadOnly = errors.New("bootstrap SSH agent is read-only")

func (readOnlyGitAgent) Add(agent.AddedKey) error   { return errGitAgentReadOnly }
func (readOnlyGitAgent) Remove(ssh.PublicKey) error { return errGitAgentReadOnly }
func (readOnlyGitAgent) RemoveAll() error           { return errGitAgentReadOnly }
func (readOnlyGitAgent) Lock([]byte) error          { return errGitAgentReadOnly }
func (readOnlyGitAgent) Unlock([]byte) error        { return errGitAgentReadOnly }

func (a readOnlyGitAgent) SignWithFlags(key ssh.PublicKey, data []byte, flags agent.SignatureFlags) (*ssh.Signature, error) {
	return a.Agent.(agent.ExtendedAgent).SignWithFlags(key, data, flags)
}

func (readOnlyGitAgent) Extension(string, []byte) ([]byte, error) {
	return nil, agent.ErrExtensionUnsupported
}

func memoryGitSSH(env []string, secret string) ([]string, func(), error) {
	key, err := ssh.ParseRawPrivateKey([]byte(secret))
	if err != nil {
		return nil, nil, errors.New("Git SSH bootstrap requires a valid unencrypted private key in the credential inventory")
	}
	keyring := agent.NewKeyring()
	if err := keyring.Add(agent.AddedKey{PrivateKey: key}); err != nil {
		return nil, nil, errors.New("could not load the Git SSH key into the bootstrap agent")
	}
	dir, err := os.MkdirTemp("", "aib-git-agent-")
	if err != nil {
		return nil, nil, err
	}
	socket := filepath.Join(dir, "agent")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		_ = os.Remove(dir)
		return nil, nil, err
	}
	if err := os.Chmod(socket, 0600); err != nil {
		_ = listener.Close()
		_ = os.Remove(dir)
		return nil, nil, err
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	connections := map[net.Conn]struct{}{}
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			connections[conn] = struct{}{}
			mu.Unlock()
			wg.Go(func() {
				defer conn.Close()
				_ = agent.ServeAgent(readOnlyGitAgent{keyring}, conn)
				mu.Lock()
				delete(connections, conn)
				mu.Unlock()
			})
		}
	}()
	cleanup := sync.OnceFunc(func() {
		_ = listener.Close()
		<-acceptDone
		mu.Lock()
		for conn := range connections {
			_ = conn.Close()
		}
		mu.Unlock()
		wg.Wait()
		_ = keyring.RemoveAll()
		_ = os.Remove(dir)
	})
	// Ignore ambient SSH identities and forwarding settings. Host keys must
	// already be trusted by the Node operator.
	out := env[:0]
	for _, entry := range env {
		if len(entry) < len("SSH_AUTH_SOCK=") || entry[:len("SSH_AUTH_SOCK=")] != "SSH_AUTH_SOCK=" {
			out = append(out, entry)
		}
	}
	return append(out, "SSH_AUTH_SOCK="+socket,
		"GIT_SSH_COMMAND=ssh -F /dev/null -o BatchMode=yes -o IdentityFile=none -o StrictHostKeyChecking=yes -o ForwardAgent=no"), cleanup, nil
}
