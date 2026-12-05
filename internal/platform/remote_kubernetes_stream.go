package platform

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/httpstream"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	utilexec "k8s.io/client-go/util/exec"
)

func (k *remoteKube) verifyPod(ctx context.Context, t *RemotePodTarget) error {
	if t == nil || !validNamespace(t.Namespace) || t.Namespace == "" || !validKubeName(t.PodName) || t.PodUID == "" || !validKubeName(t.Container) {
		return remoteInvalid("Pod/container identity")
	}
	pod, err := k.core.Pods(t.Namespace).Get(ctx, t.PodName, metav1.GetOptions{})
	if err != nil {
		return kubeError(err, false)
	}
	if string(pod.UID) != t.PodUID {
		return remoteError("TARGET_REPLACED", "Pod was replaced; select it again")
	}
	for _, c := range pod.Spec.Containers {
		if c.Name == t.Container {
			return nil
		}
	}
	return remoteError("CONTAINER_NOT_FOUND", "Selected container no longer exists in this Pod")
}

func (m *remoteManager) runKubernetesStream(h *remoteHandle, open *RemoteOpen, out io.Writer, active func()) error {
	return m.runKubernetesStreamMode(h, open, out, active, true)
}

func (m *remoteManager) runKubernetesStreamMode(h *remoteHandle, open *RemoteOpen, out io.Writer, active func(), interactive bool) error {
	k, err := newRemoteKube(open.RemoteGrant)
	if err != nil {
		return err
	}
	if err = k.verifyPod(h.ctx, open.Target); err != nil {
		return err
	}
	t := open.Target
	if open.Kind == "kubernetes_logs" {
		connectContext, connectCancel := context.WithCancel(h.ctx)
		defer connectCancel()
		connectTimer := time.AfterFunc(20*time.Second, connectCancel)
		defer connectTimer.Stop()
		streamConfig := rest.CopyConfig(k.config)
		streamConfig.Timeout = 0
		httpClient, err := rest.HTTPClientFor(streamConfig)
		if err != nil {
			return remoteError("INVALID_CREDENTIAL", "Kubernetes TLS credentials could not be loaded")
		}
		httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		streamClient, err := coretyped.NewForConfigAndClient(streamConfig, httpClient)
		if err != nil {
			return remoteInvalid("Kubernetes log client")
		}
		opts := &corev1.PodLogOptions{Container: t.Container, TailLines: ptrInt64(200), Follow: true}
		if open.Logs != nil {
			opts.Follow = open.Logs.Follow
			opts.Timestamps = open.Logs.Timestamps
			if open.Logs.TailLines != nil {
				opts.TailLines = open.Logs.TailLines
			}
		}
		if *opts.TailLines < 0 || *opts.TailLines > 10000 {
			return remoteInvalid("log tail size")
		}
		stream, err := streamClient.Pods(t.Namespace).GetLogs(t.PodName, opts).Stream(connectContext)
		if err != nil {
			return kubeError(err, false)
		}
		defer stream.Close()
		connectTimer.Stop()
		active()
		var source io.Reader = stream
		if !interactive {
			source = io.LimitReader(stream, deviceOutputLimit+1)
		}
		if err = copyRemoteStream(out, source); err != nil && h.ctx.Err() == nil {
			return kubeError(err, false)
		}
		return nil
	}
	if err = boundedCommand(open.Command); err != nil {
		return err
	}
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
	// Stream transports must not inherit the ordinary HTTP request deadline.
	cfg := rest.CopyConfig(k.config)
	cfg.Timeout = 0
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	connectTimer := time.AfterFunc(20*time.Second, cancel)
	defer connectTimer.Stop()
	var activeOnce sync.Once
	cfg.WrapTransport = func(next http.RoundTripper) http.RoundTripper {
		return remoteRoundTripper(func(request *http.Request) (*http.Response, error) {
			response, err := next.RoundTrip(request)
			if err == nil && response.StatusCode == http.StatusSwitchingProtocols {
				activeOnce.Do(func() { connectTimer.Stop(); active() })
			}
			return response, err
		})
	}
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	execURL := k.core.RESTClient().Post().Resource("pods").Name(t.PodName).Namespace(t.Namespace).SubResource("exec").VersionedParams(&corev1.PodExecOptions{Container: t.Container, Command: open.Command, Stdin: interactive, Stdout: true, Stderr: !interactive, TTY: interactive}, runtime.NewParameterCodec(scheme)).URL()
	primary, err := remotecommand.NewWebSocketExecutor(cfg, http.MethodGet, execURL.String())
	if err != nil {
		return remoteError("KUBERNETES_EXEC_UNAVAILABLE", "Could not create the Kubernetes WebSocket transport")
	}
	wrapper, upgrader, err := spdy.RoundTripperFor(cfg)
	if err != nil {
		return remoteError("KUBERNETES_EXEC_UNAVAILABLE", "Could not create the Kubernetes fallback transport")
	}
	secondary, err := remotecommand.NewSPDYExecutorRejectRedirects(wrapper, upgrader, http.MethodPost, execURL)
	if err != nil {
		return remoteError("KUBERNETES_EXEC_UNAVAILABLE", "Could not create the Kubernetes fallback transport")
	}
	var fallbackTargetError error
	executor, err := remotecommand.NewFallbackExecutor(primary, secondary, func(streamErr error) bool {
		if !allowKubeExecFallback(streamErr) {
			return false
		}
		fallbackTargetError = k.verifyPod(ctx, t)
		return fallbackTargetError == nil
	})
	if err != nil {
		return remoteError("KUBERNETES_EXEC_UNAVAILABLE", "Could not create the Kubernetes executor")
	}
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case b := <-h.input:
				if _, e := writer.Write(b); e != nil {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	stop := context.AfterFunc(ctx, func() { reader.Close(); writer.Close() })
	defer stop()
	sizes := &remoteTerminalSizes{ctx: ctx, resize: h.resize, initial: &remotecommand.TerminalSize{Width: uint16(cols), Height: uint16(rows)}}
	// An exec request is never replayed after it reaches an upgraded stream.
	// The official fallback predicate recognizes only negotiation failures.
	opts := remotecommand.StreamOptions{Stdout: out, Stderr: out, Tty: interactive}
	if interactive {
		opts.Stdin, opts.TerminalSizeQueue = reader, sizes
	}
	err = executor.StreamWithContext(ctx, opts)
	cancel()
	reader.Close()
	writer.Close()
	wg.Wait()
	if fallbackTargetError != nil {
		return fallbackTargetError
	}
	var exit utilexec.ExitError
	if errors.As(err, &exit) {
		return &remoteSSHExit{code: exit.ExitStatus()}
	}
	return kubeError(err, false)
}

type remoteRoundTripper func(*http.Request) (*http.Response, error)

func (f remoteRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
func allowKubeExecFallback(err error) bool {
	if apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) {
		return false
	}
	if !httpstream.IsUpgradeFailure(err) {
		return false
	}
	// A plain HTTP rejection is wrapped as UpgradeFailureError too. Only
	// pre-upgrade negotiation failures qualify, never RBAC, redirects, 5xx,
	// or a connected stream that negotiated an unexpected protocol.
	for _, status := range []string{"(400 Bad Request)", "(405 Method Not Allowed)", "(426 Upgrade Required)"} {
		if strings.Contains(err.Error(), status) {
			return true
		}
	}
	return false
}
func ptrInt64(v int64) *int64 { return &v }

type remoteTerminalSizes struct {
	ctx     context.Context
	resize  <-chan remoteSize
	initial *remotecommand.TerminalSize
}

func (s *remoteTerminalSizes) Next() *remotecommand.TerminalSize {
	if s.initial != nil {
		v := s.initial
		s.initial = nil
		return v
	}
	select {
	case size := <-s.resize:
		return &remotecommand.TerminalSize{Width: uint16(size.cols), Height: uint16(size.rows)}
	case <-s.ctx.Done():
		return nil
	}
}
