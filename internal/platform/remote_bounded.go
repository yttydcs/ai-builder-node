package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const deviceOutputLimit = 128 << 10

// Stdout and stderr can arrive concurrently. Continue draining after the limit
// so a verbose remote command can still exit normally without unbounded memory.
type boundedRemoteOutput struct {
	mu        sync.Mutex
	buffer    bytes.Buffer
	truncated bool
}

func (b *boundedRemoteOutput) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	remaining := deviceOutputLimit - b.buffer.Len()
	if n > remaining {
		p, b.truncated = p[:remaining], true
	}
	_, err := b.buffer.Write(p)
	return n, err
}

type boundedRemoteResult struct {
	Output     string `json:"output"`
	Truncated  bool   `json:"truncated"`
	ExitCode   int    `json:"exitCode"`
	StatusCode int    `json:"statusCode,omitempty"`
}

func (m *remoteManager) runRemoteOperation(ctx context.Context, r RemoteRequest) (json.RawMessage, error) {
	timeout := r.TimeoutSeconds
	if timeout == 0 {
		timeout = 60
		switch r.Kind {
		case "ssh_exec", "http_request", "kubernetes_logs", "kubernetes_exec", "kubernetes_action":
			timeout = 30
		}
	}
	if timeout < 1 || timeout > 60 {
		return nil, remoteInvalid("timeoutSeconds (1..60)")
	}
	if r.Kind == "http_request" {
		timeout = min(timeout, 30)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(timeout)*time.Second)
	defer cancel()
	var result boundedRemoteResult
	var err error
	switch r.Kind {
	case "ssh_exec":
		result, err = m.runSSHExec(ctx, r)
	case "http_request":
		result, err = runRemoteHTTP(ctx, r)
	case "kubernetes_logs", "kubernetes_exec":
		result, err = runBoundedKubernetes(ctx, r)
	case "kubernetes_cluster_ensure_pod", "kubernetes_cluster_delete_pod":
		return runKubernetesClusterOperation(ctx, r)
	case "kubernetes_node_ensure", "kubernetes_node_delete":
		return runKubernetesNodeOperation(ctx, r)
	case "kubernetes_action":
		return runRuntimeKubernetesAction(ctx, r)
	default:
		return runKubernetesOperation(ctx, r)
	}
	if ctx.Err() != nil {
		return nil, remoteError("TIMEOUT", "Remote request timed out or was canceled; verify its outcome before retrying")
	}
	if err != nil {
		return nil, err
	}
	// A server may echo the authentication material. Do not send it back to an
	// Agent even when it appears in the remote response rather than a header.
	for _, secret := range remoteGrantSecrets(r.RemoteGrant) {
		result.Output = strings.ReplaceAll(result.Output, secret, "[redacted]")
	}
	if len(result.Output) > deviceOutputLimit {
		result.Output, result.Truncated = result.Output[:deviceOutputLimit], true
	}
	result.Output = strings.ToValidUTF8(result.Output, "")
	return json.Marshal(result)
}

func remoteGrantSecrets(g RemoteGrant) []string {
	secrets := []string{}
	add := func(v string) {
		if v != "" {
			secrets = append(secrets, v)
		}
	}
	add(g.Credential.Secret)
	if g.Credential.Type == "kubeconfig" {
		if cfg, err := kubeRESTConfig(g); err == nil {
			add(cfg.BearerToken)
			add(cfg.Password)
			add(string(cfg.KeyData))
		}
	}
	return secrets
}

func (m *remoteManager) runSSHExec(ctx context.Context, r RemoteRequest) (boundedRemoteResult, error) {
	var result boundedRemoteResult
	if r.SSHHostKeyFingerprint == "" || strings.TrimSpace(r.Command) == "" || len(r.Command) > 32768 || strings.ContainsRune(r.Command, 0) {
		return result, remoteInvalid("SSH command or confirmed host key")
	}
	client, cleanup, err := dialRemoteSSH(ctx, r.RemoteGrant, m.knownHosts)
	if err != nil {
		return result, err
	}
	defer cleanup()
	session, err := client.NewSession()
	if err != nil {
		return result, remoteError("SSH_SESSION_FAILED", "SSH server refused a session")
	}
	defer session.Close()
	var output boundedRemoteOutput
	// Run with a shared capped writer is the bounded equivalent of CombinedOutput;
	// CombinedOutput itself retains the entire response in a bytes.Buffer.
	session.Stdout, session.Stderr = &output, &output
	err = session.Run(r.Command)
	var exit interface{ ExitStatus() int }
	if errors.As(err, &exit) {
		result.ExitCode = exit.ExitStatus()
	} else if err != nil {
		return result, remoteError("SSH_CONNECTION_LOST", "SSH execution ended without a confirmed exit status")
	}
	result.Output, result.Truncated = output.buffer.String(), output.truncated
	return result, nil
}

func runRemoteHTTP(ctx context.Context, r RemoteRequest) (boundedRemoteResult, error) {
	var result boundedRemoteResult
	endpoint, err := url.Parse(r.Endpoint)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || endpoint.Scheme != "http" && endpoint.Scheme != "https" {
		return result, remoteInvalid("HTTP endpoint")
	}
	ref, err := url.Parse(r.Path)
	if err != nil || ref.IsAbs() || ref.Host != "" || ref.User != nil || ref.Fragment != "" || strings.ContainsAny(r.Path, "\\\x00\r\n") || r.Path != "" && !strings.HasPrefix(r.Path, "/") || len(r.Path) > 4096 || len(r.Body) > 128<<10 {
		return result, remoteInvalid("device-relative HTTP path or body")
	}
	switch r.Method {
	case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE":
	default:
		return result, remoteInvalid("HTTP method")
	}
	if r.Credential.Type != "api_key" && r.Credential.Type != "password" || strings.ContainsAny(r.Credential.Secret, "\r\n") {
		return result, remoteError("INVALID_CREDENTIAL", "HTTP requires an API key or password")
	}
	// Append beneath the configured endpoint path; a request cannot select a
	// different origin or escape a path prefix containing the device API.
	for _, part := range strings.Split(ref.Path, "/") {
		if part == ".." || part == "." {
			return result, remoteInvalid("HTTP path segments")
		}
	}
	endpoint.Path = strings.TrimRight(endpoint.Path, "/") + ref.Path
	endpoint.RawPath = ""
	endpoint.RawQuery = ref.RawQuery
	request, err := http.NewRequestWithContext(ctx, r.Method, endpoint.String(), strings.NewReader(r.Body))
	if err != nil {
		return result, remoteInvalid("HTTP request")
	}
	request.Header.Set("Authorization", "Bearer "+r.Credential.Secret)
	client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(request)
	if err != nil {
		return result, remoteError("CONNECTION_FAILED", "HTTP device request failed; check its endpoint, TLS and connectivity")
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, deviceOutputLimit+1))
	if err != nil {
		return result, remoteError("CONNECTION_FAILED", "HTTP device response could not be read")
	}
	result.Truncated = len(body) > deviceOutputLimit
	if result.Truncated {
		body = body[:deviceOutputLimit]
	}
	result.Output, result.StatusCode = string(body), response.StatusCode
	return result, nil
}
