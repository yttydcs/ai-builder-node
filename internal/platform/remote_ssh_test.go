package platform

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

type fakeRemoteSSH struct {
	listener  net.Listener
	signer    ssh.Signer
	passwords atomic.Int32
	sizes     chan remoteSize
	closed    chan struct{}
	mu        sync.Mutex
	conns     []net.Conn
	exec      func(ssh.Channel, string)
}

func newFakeRemoteSSH(t *testing.T) *fakeRemoteSSH {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeRemoteSSH{listener: listener, signer: signer, sizes: make(chan remoteSize, 20), closed: make(chan struct{})}
	cfg := &ssh.ServerConfig{PasswordCallback: func(_ ssh.ConnMetadata, p []byte) (*ssh.Permissions, error) { f.passwords.Add(1); return nil, nil }}
	cfg.AddHostKey(signer)
	go func() {
		defer close(f.closed)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns = append(f.conns, conn)
			f.mu.Unlock()
			go f.accept(conn, cfg)
		}
	}()
	t.Cleanup(func() {
		listener.Close()
		f.mu.Lock()
		for _, c := range f.conns {
			c.Close()
		}
		f.mu.Unlock()
		<-f.closed
	})
	return f
}
func (f *fakeRemoteSSH) accept(conn net.Conn, cfg *ssh.ServerConfig) {
	defer conn.Close()
	server, channels, requests, err := ssh.NewServerConn(conn, cfg)
	if err != nil {
		return
	}
	defer server.Close()
	go ssh.DiscardRequests(requests)
	for channel := range channels {
		if channel.ChannelType() != "session" {
			channel.Reject(ssh.UnknownChannelType, "session only")
			continue
		}
		stream, requests, err := channel.Accept()
		if err != nil {
			return
		}
		go func() {
			defer stream.Close()
			for request := range requests {
				switch request.Type {
				case "exec":
					var command struct{ Command string }
					if f.exec == nil || ssh.Unmarshal(request.Payload, &command) != nil {
						request.Reply(false, nil)
						continue
					}
					request.Reply(true, nil)
					f.exec(stream, command.Command)
				case "pty-req":
					var payload struct {
						Term                      string
						Cols, Rows, Width, Height uint32
						Modes                     string
					}
					if ssh.Unmarshal(request.Payload, &payload) == nil {
						f.sizes <- remoteSize{int(payload.Cols), int(payload.Rows)}
					}
					request.Reply(true, nil)
				case "window-change":
					var payload struct{ Cols, Rows, Width, Height uint32 }
					if ssh.Unmarshal(request.Payload, &payload) == nil {
						f.sizes <- remoteSize{int(payload.Cols), int(payload.Rows)}
					}
				case "shell":
					request.Reply(true, nil)
					go func() { _, _ = io.Copy(stream, stream) }()
				default:
					request.Reply(false, nil)
				}
			}
		}()
	}
}
func (f *fakeRemoteSSH) grant() RemoteGrant {
	return RemoteGrant{Endpoint: "ssh://" + f.listener.Addr().String(), Username: "synthetic", Credential: RemoteCredential{Type: "password", Secret: "fixture-only"}, SSHHostKeyFingerprint: ssh.FingerprintSHA256(f.signer.PublicKey())}
}
func receiveRemote(t *testing.T, ch <-chan RemoteEnvelope, predicate func(RemoteEnvelope) bool) RemoteEnvelope {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case e := <-ch:
			if predicate(e) {
				return e
			}
		case <-timer.C:
			t.Fatal("remote message did not arrive")
			return RemoteEnvelope{}
		}
	}
}

func TestRemoteSSHTrustRejectsBeforePasswordAndDoesNotWriteKnownHosts(t *testing.T) {
	f := newFakeRemoteSSH(t)
	grant := f.grant()
	grant.SSHHostKeyFingerprint = ""
	path := filepath.Join(t.TempDir(), "known_hosts")
	for _, test := range []struct {
		name, pin string
		files     []string
		code      string
	}{{"unknown", "", []string{}, "SSH_HOST_KEY_UNKNOWN"}, {"changed", "SHA256:wrong", []string{}, "SSH_HOST_KEY_CHANGED"}} {
		t.Run(test.name, func(t *testing.T) {
			grant.SSHHostKeyFingerprint = test.pin
			callback, e := sshHostVerifier(grant, test.files)
			if e != nil {
				t.Fatal(e)
			}
			conn, e := net.Dial("tcp", f.listener.Addr().String())
			if e != nil {
				t.Fatal(e)
			}
			defer conn.Close()
			_, _, _, e = ssh.NewClientConn(conn, f.listener.Addr().String(), &ssh.ClientConfig{User: "synthetic", Auth: []ssh.AuthMethod{ssh.Password("fixture")}, HostKeyCallback: callback})
			envelope := errorEnvelope(e)
			if envelope.ErrorCode != test.code || envelope.HostKeyChallenge == nil {
				t.Fatalf("wrong challenge: %+v", envelope)
			}
			if envelope.HostKeyChallenge.Port == 0 || envelope.HostKeyChallenge.ID == "" {
				t.Fatal("challenge is not bound to target")
			}
		})
	}
	if f.passwords.Load() != 0 {
		t.Fatal("password was transmitted before host trust")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("known_hosts unexpectedly written")
	}
	line := knownhosts.Line([]string{knownhosts.Normalize(f.listener.Addr().String())}, f.signer.PublicKey()) + "\n"
	if err := os.WriteFile(path, []byte(line), 0600); err != nil {
		t.Fatal(err)
	}
	grant.SSHHostKeyFingerprint = ""
	callback, err := sshHostVerifier(grant, []string{path})
	if err != nil {
		t.Fatal(err)
	}
	if err = callback(f.listener.Addr().String(), f.listener.Addr(), f.signer.PublicKey()); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(path)
	if string(after) != line {
		t.Fatal("public trust file changed")
	}
	grant = f.grant()
	for _, file := range []string{filepath.Join(t.TempDir(), "missing-known-hosts"), path} {
		if file == path {
			if err := os.WriteFile(path, []byte("invalid known_hosts syntax"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		verify, err := sshHostVerifier(grant, []string{file})
		if err != nil {
			t.Fatalf("explicit pin depended on known_hosts: %v", err)
		}
		if err = verify(f.listener.Addr().String(), f.listener.Addr(), f.signer.PublicKey()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRemoteSSHTwoPTYsResizeEpochAndRelayCancellation(t *testing.T) {
	f := newFakeRemoteSSH(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	messages := make(chan RemoteEnvelope, 100)
	m := newRemoteManager(ctx, func(e RemoteEnvelope) error { messages <- e; return nil })
	defer m.shutdown()
	for _, id := range []string{"shell-one", "shell-two"} {
		m.handle(RemoteEnvelope{Type: "start_session", SessionID: id, Epoch: 1, Open: &RemoteOpen{RemoteGrant: f.grant(), Kind: "ssh", Cols: 80, Rows: 24}})
		receiveRemote(t, messages, func(e RemoteEnvelope) bool {
			return e.SessionID == id && e.Session != nil && e.Session.Status == "active"
		})
	}
	for _, id := range []string{"shell-one", "shell-two"} {
		m.handle(RemoteEnvelope{Type: "input", SessionID: id, Epoch: 1, Data: base64.StdEncoding.EncodeToString([]byte(id + "\n"))})
		e := receiveRemote(t, messages, func(e RemoteEnvelope) bool { return e.Type == "output" && e.SessionID == id })
		data, _ := base64.StdEncoding.DecodeString(e.Data)
		if !strings.Contains(string(data), id) {
			t.Fatal("PTY output crossed session")
		}
	}
	m.handle(RemoteEnvelope{Type: "resize", SessionID: "shell-one", Epoch: 1, Cols: 120, Rows: 33})
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		select {
		case size := <-f.sizes:
			if size == (remoteSize{120, 33}) {
				goto resized
			}
		case <-timer.C:
			t.Fatal("window-change not delivered")
		}
	}
resized:
	m.handle(RemoteEnvelope{Type: "close_session", SessionID: "shell-one", Epoch: 99})
	m.mu.Lock()
	alive := m.sessions["shell-one"] != nil
	m.mu.Unlock()
	if !alive {
		t.Fatal("stale epoch closed a terminal")
	}
	cancel()
	m.shutdown()
	m.mu.Lock()
	remaining := len(m.sessions)
	m.mu.Unlock()
	if remaining != 0 {
		t.Fatal("relay cancellation retained remote shells")
	}
}

func TestRemoteRelayTLSAndInputBoundaries(t *testing.T) {
	for _, origin := range []string{"http://remote.example", "http://192.0.2.1:80", "https://user:secret@host"} {
		if _, err := remoteRelayURL(origin); err == nil {
			t.Fatalf("accepted unsafe origin %s", origin)
		}
	}
	for _, origin := range []string{"http://127.0.0.1:1234", "http://[::1]:1234", "https://controller.example"} {
		if _, err := remoteRelayURL(origin); err != nil {
			t.Fatal(err)
		}
	}
	if err := boundedCommand([]string{"sh", "-c", "printf 'real argument array'"}); err != nil {
		t.Fatal(err)
	}
	if err := boundedCommand([]string{"bad\x00arg"}); err == nil {
		t.Fatal("NUL command accepted")
	}
}

func TestRemoteSSHChangedKnownHostsChallengesWithoutAuthentication(t *testing.T) {
	f := newFakeRemoteSSH(t)
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	old, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "known_hosts")
	line := knownhosts.Line([]string{knownhosts.Normalize(f.listener.Addr().String())}, old.PublicKey()) + "\n"
	if err = os.WriteFile(path, []byte(line), 0600); err != nil {
		t.Fatal(err)
	}
	grant := f.grant()
	grant.SSHHostKeyFingerprint = ""
	verify, err := sshHostVerifier(grant, []string{path})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", f.listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _, _, err = ssh.NewClientConn(conn, f.listener.Addr().String(), &ssh.ClientConfig{User: "synthetic", Auth: []ssh.AuthMethod{ssh.Password("fixture-only")}, HostKeyCallback: verify})
	envelope := errorEnvelope(err)
	if envelope.ErrorCode != "SSH_HOST_KEY_CHANGED" || envelope.HostKeyChallenge == nil || envelope.HostKeyChallenge.PreviousFingerprint != ssh.FingerprintSHA256(old.PublicKey()) || f.passwords.Load() != 0 {
		t.Fatalf("changed host was not isolated: %+v", envelope)
	}
	after, _ := os.ReadFile(path)
	if string(after) != line {
		t.Fatal("known_hosts mutated")
	}
}
