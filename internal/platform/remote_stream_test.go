package platform

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func newRelayTestServer(t *testing.T, handler func(*websocket.Conn)) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		handler(conn)
	}))
	t.Cleanup(server.Close)
	return server
}

func fakeExecHandler(t *testing.T, execCount *atomic.Int32, resize chan string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/exec"):
			execCount.Add(1)
			command := r.URL.Query().Get("command")
			if r.URL.Query().Get("container") != "main" || (command != "sh" && command != "/bin/sh") {
				t.Error("exec target/argv changed")
			}
			ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"v5.channel.k8s.io"}})
			if err != nil {
				return
			}
			defer ws.CloseNow()
			ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			defer cancel()
			_ = ws.Write(ctx, websocket.MessageBinary, append([]byte{1}, []byte("fixture-ready\n")...))
			for {
				_, data, err := ws.Read(ctx)
				if err != nil {
					return
				}
				if len(data) < 1 {
					continue
				}
				switch data[0] {
				case 0:
					_ = ws.Write(ctx, websocket.MessageBinary, append([]byte{1}, data[1:]...))
				case 4:
					select {
					case resize <- string(data[1:]):
					default:
					}
				}
			}
		case strings.HasSuffix(r.URL.Path, "/log"):
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("synthetic-log\n"))
		case strings.HasSuffix(r.URL.Path, "/pods/pod"):
			writeKubeJSON(w, corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "test", UID: types.UID("pod-uid"), ResourceVersion: "1"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}})
		default:
			kubeStatus(w, 404, metav1.StatusReasonNotFound)
		}
	}
}
func TestRemoteKubernetesRealV5ExecInputResizeAndLogs(t *testing.T) {
	var execCount atomic.Int32
	resize := make(chan string, 10)
	grant, _ := fakeKubeGrant(t, fakeExecHandler(t, &execCount, resize))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	messages := make(chan RemoteEnvelope, 100)
	m := newRemoteManager(ctx, func(e RemoteEnvelope) error { messages <- e; return nil })
	defer m.shutdown()
	target := &RemotePodTarget{Namespace: "test", PodName: "pod", PodUID: "pod-uid", Container: "main"}
	m.handle(RemoteEnvelope{Type: "start_session", SessionID: "exec-test", Epoch: 1, Open: &RemoteOpen{RemoteGrant: grant, Kind: "kubernetes_exec", Target: target, Command: []string{"sh"}, Cols: 80, Rows: 24}})
	receiveRemote(t, messages, func(e RemoteEnvelope) bool { return e.Type == "output" && e.SessionID == "exec-test" })
	m.handle(RemoteEnvelope{Type: "input", SessionID: "exec-test", Epoch: 1, Data: base64.StdEncoding.EncodeToString([]byte("echoed-input\n"))})
	e := receiveRemote(t, messages, func(e RemoteEnvelope) bool {
		data, _ := base64.StdEncoding.DecodeString(e.Data)
		return e.Type == "output" && strings.Contains(string(data), "echoed-input")
	})
	if e.Sequence < 2 {
		t.Fatal("output sequence did not advance")
	}
	m.handle(RemoteEnvelope{Type: "resize", SessionID: "exec-test", Epoch: 1, Cols: 111, Rows: 35})
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case value := <-resize:
			var size map[string]uint16
			_ = json.Unmarshal([]byte(value), &size)
			if size["Width"] == 111 && size["Height"] == 35 {
				goto resized
			}
		case <-timer.C:
			t.Fatal("v5 resize missing")
		}
	}
resized:
	m.handle(RemoteEnvelope{Type: "start_session", SessionID: "logs-test", Epoch: 1, Open: &RemoteOpen{RemoteGrant: grant, Kind: "kubernetes_logs", Target: target, Logs: &RemoteLogOptions{Follow: false}}})
	e = receiveRemote(t, messages, func(e RemoteEnvelope) bool { return e.Type == "output" && e.SessionID == "logs-test" })
	data, _ := base64.StdEncoding.DecodeString(e.Data)
	if string(data) != "synthetic-log\n" {
		t.Fatal("log stream changed")
	}
	if execCount.Load() != 1 {
		t.Fatal("exec was replayed")
	}
	cancel()
	m.shutdown()
}

func TestRemoteRelayHandshakeAndDisconnectClosesOnlyRemote(t *testing.T) {
	f := newFakeRemoteSSH(t)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server := newRelayTestServer(t, func(conn *websocket.Conn) {
		defer conn.CloseNow()
		_, raw, err := conn.Read(ctx)
		if err != nil {
			done <- err
			return
		}
		var hello RemoteEnvelope
		_ = json.Unmarshal(raw, &hello)
		if hello.Type != "hello" || hello.InstanceID != "instance-test" || hello.ProtocolVersion != 1 {
			t.Error("bad hello")
		}
		write := func(e RemoteEnvelope) {
			b, _ := json.Marshal(e)
			if err := conn.Write(ctx, websocket.MessageText, b); err != nil {
				t.Error(err)
			}
		}
		write(RemoteEnvelope{Type: "hello_ack", ProtocolVersion: 1})
		write(RemoteEnvelope{Type: "start_session", SessionID: "relay-shell", Epoch: 1, Open: &RemoteOpen{RemoteGrant: f.grant(), Kind: "ssh", Cols: 80, Rows: 24}})
		for {
			_, raw, err = conn.Read(ctx)
			if err != nil {
				done <- err
				return
			}
			var e RemoteEnvelope
			_ = json.Unmarshal(raw, &e)
			if e.Session != nil && e.Session.Status == "active" {
				done <- nil
				return
			}
		}
	})
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- serveRemoteRelay(ctx, conn, "instance-test") }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("relay did not start shell")
	}
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("relay loss failed to cancel remote manager")
	}
}

func TestRemoteKubernetesExecRBACNeverActivatesOrFallsBack(t *testing.T) {
	var execCount, active atomic.Int32
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/exec") {
			execCount.Add(1)
			kubeStatus(w, 403, metav1.StatusReasonForbidden)
			return
		}
		writeKubeJSON(w, corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: types.UID("pod-uid")}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}})
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := &remoteHandle{ctx: ctx, cancel: cancel, input: make(chan []byte, 1), resize: make(chan remoteSize, 1)}
	m := newRemoteManager(ctx, func(RemoteEnvelope) error { return nil })
	err := m.runKubernetesStream(h, &RemoteOpen{RemoteGrant: grant, Kind: "kubernetes_exec", Target: &RemotePodTarget{Namespace: "test", PodName: "pod", PodUID: "pod-uid", Container: "main"}, Command: []string{"sh"}}, io.Discard, func() { active.Add(1) })
	if execCount.Load() != 1 || active.Load() != 0 || errorEnvelope(err).ErrorCode != "KUBERNETES_FORBIDDEN" {
		t.Fatalf("RBAC retried or appeared active: attempts=%d active=%d err=%v", execCount.Load(), active.Load(), err)
	}
}

func TestRemoteKubernetesExecFallbackRechecksPodIdentity(t *testing.T) {
	var podReads, execCount atomic.Int32
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/exec") {
			execCount.Add(1)
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		uid := "pod-uid"
		if podReads.Add(1) > 1 {
			uid = "replacement"
		}
		writeKubeJSON(w, corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: types.UID(uid)}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}})
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := &remoteHandle{ctx: ctx, cancel: cancel, input: make(chan []byte, 1), resize: make(chan remoteSize, 1)}
	m := newRemoteManager(ctx, func(RemoteEnvelope) error { return nil })
	err := m.runKubernetesStream(h, &RemoteOpen{RemoteGrant: grant, Kind: "kubernetes_exec", Target: &RemotePodTarget{Namespace: "test", PodName: "pod", PodUID: "pod-uid", Container: "main"}, Command: []string{"sh"}}, io.Discard, func() { t.Error("replaced Pod became active") })
	if podReads.Load() != 2 || execCount.Load() != 1 || errorEnvelope(err).ErrorCode != "TARGET_REPLACED" {
		t.Fatalf("fallback ignored replaced Pod: reads=%d attempts=%d err=%v", podReads.Load(), execCount.Load(), err)
	}
}

func TestRemoteRelayHistoryLimitReturnsActionableFailureWithoutReplay(t *testing.T) {
	messages := make(chan RemoteEnvelope, 10)
	m := newRemoteManager(context.Background(), func(e RemoteEnvelope) error { messages <- e; return nil })
	for i := 0; i < 4096; i++ {
		id := fmt.Sprintf("used-%d", i)
		m.seenSessions[id] = true
		m.seenOperations[id] = true
	}
	m.handle(RemoteEnvelope{Type: "start_session", SessionID: "fresh-session", Epoch: 1, Open: &RemoteOpen{Kind: "ssh"}})
	m.handle(RemoteEnvelope{Type: "run_operation", OperationID: "fresh-operation", Request: &RemoteRequest{Kind: "nodes"}})
	for i := 0; i < 2; i++ {
		e := <-messages
		if e.ErrorCode != "LIMIT" || !strings.Contains(e.Message, "reconnect") {
			t.Fatalf("limit silently timed out: %+v", e)
		}
	}
	m.handle(RemoteEnvelope{Type: "start_session", SessionID: "used-0", Epoch: 1, Open: &RemoteOpen{Kind: "ssh"}})
	m.handle(RemoteEnvelope{Type: "run_operation", OperationID: "used-0", Request: &RemoteRequest{Kind: "action"}})
	if len(messages) != 0 || len(m.sessions) != 0 || len(m.operations) != 0 {
		t.Fatal("duplicate delivery replayed work")
	}
}

func TestRemoteKubernetesLogsAndExecAreNotMetadataCapped(t *testing.T) {
	for _, kind := range []string{"kubernetes_logs", "kubernetes_exec"} {
		t.Run(kind, func(t *testing.T) {
			chunk := []byte(strings.Repeat("s", 32<<10))
			total := remoteMetadataLimit + len(chunk)
			grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/pods/pod") {
					writeKubeJSON(w, corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: types.UID("pod-uid")}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}})
					return
				}
				if strings.HasSuffix(r.URL.Path, "/log") {
					w.Header().Set("Content-Type", "text/plain")
					for sent := 0; sent < total; sent += len(chunk) {
						if _, err := w.Write(chunk); err != nil {
							return
						}
					}
					return
				}
				conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"v5.channel.k8s.io"}})
				if err != nil {
					return
				}
				defer conn.CloseNow()
				for sent := 0; sent < total; sent += len(chunk) {
					if err := conn.Write(r.Context(), websocket.MessageBinary, append([]byte{1}, chunk...)); err != nil {
						return
					}
				}
				for {
					if _, _, err := conn.Read(r.Context()); err != nil {
						return
					}
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			h := &remoteHandle{ctx: ctx, cancel: cancel, input: make(chan []byte, 1), resize: make(chan remoteSize, 1)}
			out := &remoteByteCounter{}
			if kind == "kubernetes_exec" {
				out.cancel = cancel
				out.stopAfter = int64(total)
			}
			m := newRemoteManager(ctx, func(RemoteEnvelope) error { return nil })
			err := m.runKubernetesStream(h, &RemoteOpen{RemoteGrant: grant, Kind: kind, Target: &RemotePodTarget{Namespace: "test", PodName: "pod", PodUID: "pod-uid", Container: "main"}, Command: []string{"/bin/sh"}, Logs: &RemoteLogOptions{Follow: false}}, out, func() {})
			if out.bytes.Load() != int64(total) || errorEnvelope(err).ErrorCode == "RESULT_TOO_LARGE" || kind == "kubernetes_logs" && err != nil {
				t.Fatalf("stream was metadata-capped: bytes=%d expected=%d err=%v", out.bytes.Load(), total, err)
			}
		})
	}
}

type remoteByteCounter struct {
	bytes     atomic.Int64
	cancel    context.CancelFunc
	stopAfter int64
}

func (w *remoteByteCounter) Write(p []byte) (int, error) {
	n := w.bytes.Add(int64(len(p)))
	if w.cancel != nil && n >= w.stopAfter {
		w.cancel()
	}
	return len(p), nil
}
