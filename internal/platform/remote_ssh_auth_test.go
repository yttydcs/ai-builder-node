package platform

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

func TestSSHHandshakeEOFIsUnreachable(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err == nil {
			_ = conn.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _, err = dialRemoteSSH(ctx, RemoteGrant{Endpoint: "ssh://" + listener.Addr().String(), Username: "fixture", Credential: RemoteCredential{Type: "password", Secret: "test"}}, []string{})
	var failure *remoteFailure
	if !errors.As(err, &failure) || failure.code != "SSH_UNREACHABLE" {
		t.Fatalf("EOF classified as %v", err)
	}
	<-done
}

func TestSSHPasswordAuthenticationMethods(t *testing.T) {
	for _, keyboard := range []bool{false, true} {
		t.Run(fmt.Sprintf("keyboard=%v", keyboard), func(t *testing.T) {
			_, key, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			signer, err := ssh.NewSignerFromKey(key)
			if err != nil {
				t.Fatal(err)
			}
			cfg := &ssh.ServerConfig{}
			if keyboard {
				cfg.KeyboardInteractiveCallback = func(_ ssh.ConnMetadata, challenge ssh.KeyboardInteractiveChallenge) (*ssh.Permissions, error) {
					answers, err := challenge("PAM", "Password prompts", []string{"Password:", "Repeat password:"}, []bool{false, false})
					if err != nil {
						return nil, err
					}
					if len(answers) != 2 || answers[0] != "fixture-password" || answers[1] != "fixture-password" {
						return nil, errors.New("wrong answers")
					}
					return nil, nil
				}
			} else {
				cfg.PasswordCallback = func(_ ssh.ConnMetadata, password []byte) (*ssh.Permissions, error) {
					return nil, errors.New("authentication rejected")
				}
			}
			cfg.AddHostKey(signer)
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			done := make(chan struct{})
			go func() {
				defer close(done)
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				server, channels, requests, err := ssh.NewServerConn(conn, cfg)
				if err != nil {
					return
				}
				defer server.Close()
				go ssh.DiscardRequests(requests)
				for channel := range channels {
					_ = channel.Reject(ssh.Prohibited, "no channels")
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, cleanup, err := dialRemoteSSH(ctx, RemoteGrant{Endpoint: "ssh://" + listener.Addr().String(), Username: "fixture", Credential: RemoteCredential{Type: "password", Secret: "fixture-password"}, SSHHostKeyFingerprint: ssh.FingerprintSHA256(signer.PublicKey())}, nil)
			if keyboard {
				if err != nil {
					t.Fatal(err)
				}
				cleanup()
			} else {
				var failure *remoteFailure
				if !errors.As(err, &failure) || failure.code != "SSH_AUTH_FAILED" {
					t.Fatalf("authentication classified as %v", err)
				}
			}
			<-done
		})
	}
}
