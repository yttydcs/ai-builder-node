package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

func sshAddress(endpoint string) (string, string, int, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "ssh" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", "", 0, remoteInvalid("SSH endpoint")
	}
	port := 22
	if u.Port() != "" {
		port, err = strconv.Atoi(u.Port())
		if err != nil || port < 1 || port > 65535 {
			return "", "", 0, remoteInvalid("SSH port")
		}
	}
	return net.JoinHostPort(u.Hostname(), strconv.Itoa(port)), u.Hostname(), port, nil
}

func sshHostVerifier(grant RemoteGrant, files []string) (ssh.HostKeyCallback, error) {
	_, host, port, err := sshAddress(grant.Endpoint)
	if err != nil {
		return nil, err
	}
	if grant.SSHHostKeyFingerprint != "" && !strings.HasPrefix(grant.SSHHostKeyFingerprint, "SHA256:") {
		return nil, remoteInvalid("SSH host fingerprint")
	}
	if grant.SSHHostKeyFingerprint == "" && files == nil {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, remoteError("HOST_KEY_UNAVAILABLE", "Cannot locate the Node user's public known_hosts")
		}
		candidate := filepath.Join(home, ".ssh", "known_hosts")
		if _, err := os.Stat(candidate); err == nil {
			files = []string{candidate}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, remoteError("HOST_KEY_UNAVAILABLE", "Cannot read the Node user's public known_hosts")
		}
	}
	var known ssh.HostKeyCallback
	if grant.SSHHostKeyFingerprint == "" && len(files) > 0 {
		known, err = knownhosts.New(files...)
		if err != nil {
			return nil, remoteError("HOST_KEY_UNAVAILABLE", "Cannot parse the Node user's public known_hosts")
		}
	}
	return func(address string, remote net.Addr, key ssh.PublicKey) error {
		observed := ssh.FingerprintSHA256(key)
		previous := ""
		if grant.SSHHostKeyFingerprint != "" {
			if observed == grant.SSHHostKeyFingerprint {
				return nil
			}
			previous = grant.SSHHostKeyFingerprint
		} else if known != nil {
			err := known(address, remote, key)
			if err == nil {
				return nil
			}
			var mismatch *knownhosts.KeyError
			if !errors.As(err, &mismatch) {
				return remoteError("HOST_KEY_REJECTED", "SSH host key was rejected by known_hosts")
			}
			if len(mismatch.Want) > 0 {
				previous = ssh.FingerprintSHA256(mismatch.Want[0].Key)
			}
		}
		code := "SSH_HOST_KEY_UNKNOWN"
		message := "Verify and trust the SSH host key before connecting"
		if previous != "" {
			code = "SSH_HOST_KEY_CHANGED"
			message = "SSH host key changed; explicit confirmation is required"
		}
		return &remoteFailure{code: code, message: message, challenge: &RemoteHostKeyChallenge{ID: randomID(), Fingerprint: observed, PreviousFingerprint: previous, Host: host, Port: port, ExpiresAt: time.Now().UTC().Add(2 * time.Minute)}}
	}, nil
}

func dialRemoteSSH(ctx context.Context, grant RemoteGrant, knownHosts []string) (*ssh.Client, func(), error) {
	address, _, _, err := sshAddress(grant.Endpoint)
	if err != nil {
		return nil, nil, err
	}
	if grant.Username == "" || len(grant.Username) > 256 || strings.ContainsAny(grant.Username, "\x00\r\n") {
		return nil, nil, remoteInvalid("SSH username")
	}
	verify, err := sshHostVerifier(grant, knownHosts)
	if err != nil {
		return nil, nil, err
	}
	var auth []ssh.AuthMethod
	switch grant.Credential.Type {
	case "password":
		auth = []ssh.AuthMethod{ssh.Password(grant.Credential.Secret), ssh.KeyboardInteractive(func(_, _ string, questions []string, _ []bool) ([]string, error) {
			answers := make([]string, len(questions))
			for i := range questions {
				answers[i] = grant.Credential.Secret
			}
			return answers, nil
		})}
	case "ssh_key":
		signer, err := ssh.ParsePrivateKey([]byte(grant.Credential.Secret))
		if err != nil {
			return nil, nil, remoteError("INVALID_CREDENTIAL", "SSH private key could not be parsed (encrypted keys require a separate supported credential)")
		}
		auth = []ssh.AuthMethod{ssh.PublicKeys(signer)}
	default:
		return nil, nil, remoteError("INVALID_CREDENTIAL", "SSH requires a password or private-key credential")
	}
	dialer := net.Dialer{Timeout: 15 * time.Second}
	raw, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, nil, remoteError("SSH_UNREACHABLE", "SSH target could not be reached")
	}
	stopClose := context.AfterFunc(ctx, func() { raw.Close() })
	_ = raw.SetDeadline(time.Now().Add(20 * time.Second))
	// HostKeyCallback runs before user authentication; rejecting a key sends no password.
	conn, chans, requests, err := ssh.NewClientConn(raw, address, &ssh.ClientConfig{User: grant.Username, Auth: auth, HostKeyCallback: verify, Timeout: 20 * time.Second})
	if err != nil {
		stopClose()
		raw.Close()
		var rf *remoteFailure
		if errors.As(err, &rf) {
			return nil, nil, rf
		}
		var netErr net.Error
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
			return nil, nil, remoteError("TIMEOUT", "SSH handshake timed out")
		}
		if strings.Contains(strings.ToLower(err.Error()), "unable to authenticate") {
			return nil, nil, remoteError("SSH_AUTH_FAILED", "SSH authentication failed")
		}
		return nil, nil, remoteError("SSH_UNREACHABLE", "SSH connection closed before handshake completed")
	}
	_ = raw.SetDeadline(time.Time{})
	client := ssh.NewClient(conn, chans, requests)
	return client, func() { stopClose(); client.Close(); raw.Close() }, nil
}

func (m *remoteManager) runSSH(h *remoteHandle, open *RemoteOpen, out io.Writer, active func()) error {
	client, cleanup, err := dialRemoteSSH(h.ctx, open.RemoteGrant, m.knownHosts)
	if err != nil {
		return err
	}
	defer cleanup()
	session, err := client.NewSession()
	if err != nil {
		return remoteError("SSH_SESSION_FAILED", "SSH server refused a session")
	}
	defer session.Close()
	cols, rows := open.Cols, open.Rows
	if cols == 0 {
		cols = 80
	}
	if rows == 0 {
		rows = 24
	}
	if !validRemoteSize(cols, rows) {
		return remoteInvalid("terminal size")
	}
	stdin, err := session.StdinPipe()
	if err != nil {
		return remoteError("SSH_SESSION_FAILED", "SSH stdin could not be opened")
	}
	stdout, err := session.StdoutPipe()
	if err != nil {
		return remoteError("SSH_SESSION_FAILED", "SSH stdout could not be opened")
	}
	stderr, err := session.StderrPipe()
	if err != nil {
		return remoteError("SSH_SESSION_FAILED", "SSH stderr could not be opened")
	}
	if err = session.RequestPty("xterm-256color", rows, cols, ssh.TerminalModes{ssh.ECHO: 1}); err != nil {
		return remoteError("SSH_PTY_REJECTED", "SSH server refused a terminal")
	}
	if err = session.Shell(); err != nil {
		return remoteError("SSH_SHELL_REJECTED", "SSH server refused a shell")
	}
	active()
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	var workers sync.WaitGroup
	workers.Add(3)
	go func() {
		defer workers.Done()
		for {
			select {
			case b := <-h.input:
				if _, err := stdin.Write(b); err != nil {
					return
				}
			case size := <-h.resize:
				if session.WindowChange(size.rows, size.cols) != nil {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() { defer workers.Done(); _ = copyRemoteStream(out, stdout) }()
	go func() { defer workers.Done(); _ = copyRemoteStream(out, stderr) }()
	err = session.Wait()
	cancel()
	_ = session.Close()
	_ = client.Close()
	workers.Wait()
	if err != nil {
		var exit *ssh.ExitError
		if errors.As(err, &exit) {
			return &remoteSSHExit{code: exit.ExitStatus()}
		}
		return remoteError("SSH_CONNECTION_LOST", "SSH connection ended unexpectedly")
	}
	return nil
}

type remoteSSHExit struct{ code int }

func (e *remoteSSHExit) Error() string {
	return fmt.Sprintf("Remote shell exited with code %d", e.code)
}
func (e *remoteSSHExit) ExitStatus() int { return e.code }
