package platform

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/crypto/ssh"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestM4SSHBoundedExecExitPinAndCancellation(t *testing.T) {
	m3Home(t)
	f := newFakeRemoteSSH(t)
	commands := make(chan string, 4)
	f.exec = func(channel ssh.Channel, command string) {
		commands <- command
		if command == "hang" {
			io.Copy(io.Discard, channel)
			return
		}
		io.WriteString(channel, "fixture-only "+strings.Repeat("x", deviceOutputLimit+100))
		channel.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{7}))
		channel.Close()
	}
	m := newRemoteManager(context.Background(), nil)
	r := RemoteRequest{RemoteGrant: f.grant(), Kind: "ssh_exec", Command: "printf bounded", TimeoutSeconds: 5}
	raw, err := m.runRemoteOperation(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	var result boundedRemoteResult
	if json.Unmarshal(raw, &result) != nil || result.ExitCode != 7 || !result.Truncated || len(result.Output) > deviceOutputLimit || strings.Contains(result.Output, "fixture-only") {
		t.Fatal("incorrect bounded result")
	}
	if <-commands != "printf bounded" {
		t.Fatal("command changed")
	}
	before := f.passwords.Load()
	r.SSHHostKeyFingerprint = "SHA256:wrong"
	if _, err = m.runRemoteOperation(context.Background(), r); err == nil {
		t.Fatal("host key mismatch accepted")
	}
	if f.passwords.Load() != before {
		t.Fatal("password sent before host verification")
	}
	r.SSHHostKeyFingerprint = ""
	if _, err = m.runRemoteOperation(context.Background(), r); err == nil {
		t.Fatal("unpinned exec accepted")
	}
	r.RemoteGrant = f.grant()
	r.Command = "hang"
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := m.runRemoteOperation(ctx, r); done <- err }()
	select {
	case <-commands:
	case <-time.After(3 * time.Second):
		t.Fatal("SSH exec did not start")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancel succeeded")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SSH did not cancel")
	}
}

func TestM4HTTPBoundedBodyAuthOriginAndNoCredentialEcho(t *testing.T) {
	m3Home(t)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer http-fixture-secret" {
			t.Error("missing HTTP credential")
		}
		if r.URL.Path != "/api/v1/items" {
			t.Error("endpoint path not preserved", r.URL.Path)
		}
		if r.Method == "POST" {
			body, _ := io.ReadAll(r.Body)
			if string(body) != "request body" {
				t.Error("body changed")
			}
		}
		w.Header().Set("Authorization", "Bearer http-fixture-secret")
		w.WriteHeader(201)
		io.WriteString(w, "http-fixture-secret "+strings.Repeat("x", deviceOutputLimit+100))
	}))
	defer server.Close()
	m := newRemoteManager(context.Background(), nil)
	r := RemoteRequest{RemoteGrant: RemoteGrant{Endpoint: server.URL + "/api/v1", Credential: RemoteCredential{Type: "api_key", Secret: "http-fixture-secret"}}, Kind: "http_request", Method: "POST", Path: "/items", Body: "request body"}
	raw, err := m.runRemoteOperation(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	var result boundedRemoteResult
	if json.Unmarshal(raw, &result) != nil || result.StatusCode != 201 || !result.Truncated || len(result.Output) > deviceOutputLimit || strings.Contains(string(raw), "http-fixture-secret") || strings.Contains(string(raw), "Authorization") {
		t.Fatal("HTTP result leaked credential or exceeded bounds")
	}
	before := calls.Load()
	for _, path := range []string{"https://attacker.test/", "//attacker.test/", "/../outside", "/%2e%2e/outside", "/items#secret", "\\attacker"} {
		r.Path = path
		if _, err = m.runRemoteOperation(context.Background(), r); err == nil {
			t.Fatal("accepted unsafe HTTP path", path)
		}
	}
	if calls.Load() != before {
		t.Fatal("unsafe path reached device")
	}
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, server.URL+"/api/v1/items", 302) }))
	defer redirect.Close()
	r.Endpoint = redirect.URL
	r.Path = "/redirect"
	r.Method = "GET"
	r.Body = ""
	if _, err = m.runRemoteOperation(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != before {
		t.Fatal("followed credential-bearing redirect")
	}
}

func TestM4KubernetesBoundedLogsQueryActionAndTargetIdentity(t *testing.T) {
	m3Home(t)
	var patches atomic.Int32
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/namespaces/app/pods/pod/log":
			if r.URL.Query().Get("follow") == "true" || r.URL.Query().Get("tailLines") != "200" {
				t.Error("logs not bounded")
			}
			io.WriteString(w, "token=synthetic-only-token\n"+strings.Repeat("log\n", 40000))
		case r.URL.Path == "/api/v1/namespaces/app/pods/pod":
			writeKubeJSON(w, &corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "app", UID: "uid-pod"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}})
		case r.URL.Path == "/api/v1/namespaces":
			writeKubeJSON(w, &corev1.NamespaceList{Items: []corev1.Namespace{{ObjectMeta: metav1.ObjectMeta{Name: "app", UID: "uid-app", ResourceVersion: "1"}}}})
		case strings.Contains(r.URL.Path, "/deployments/web"):
			w.Header().Set("Content-Type", "application/json")
			if r.Method == "PATCH" {
				patches.Add(1)
				body, _ := io.ReadAll(r.Body)
				if !strings.Contains(string(body), "resourceVersion") || !strings.Contains(string(body), "uid") {
					t.Error("action omitted identity tests")
				}
			}
			io.WriteString(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web","namespace":"app","uid":"uid-web","resourceVersion":"3"},"spec":{"replicas":1,"template":{"metadata":{}}}}`)
		default:
			t.Error("unexpected Kubernetes request", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	})
	m := newRemoteManager(context.Background(), nil)
	tail := int64(200)
	r := RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_logs", Pod: &RemotePodTarget{Namespace: "app", PodName: "pod"}, Logs: &RemoteLogOptions{TailLines: &tail}}
	raw, err := m.runRemoteOperation(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	var result boundedRemoteResult
	if json.Unmarshal(raw, &result) != nil || !result.Truncated || len(result.Output) > deviceOutputLimit || strings.Contains(result.Output, "synthetic-only-token") || !strings.HasPrefix(result.Output, "token=[redacted]\n") {
		t.Fatal("Kubernetes logs not capped or leaked kubeconfig token")
	}
	r.Pod.PodUID = "replaced"
	if _, err = m.runRemoteOperation(context.Background(), r); err == nil {
		t.Fatal("replaced pod accepted")
	}
	r = RemoteRequest{RemoteGrant: grant, Kind: "namespaces"}
	if raw, err = m.runRemoteOperation(context.Background(), r); err != nil || !strings.Contains(string(raw), "app") {
		t.Fatal(err)
	}
	replicas := int32(2)
	r = RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_action", Action: "scale", Target: &RemoteWorkloadTarget{Kind: "Deployment", Namespace: "app", Name: "web"}, Replicas: &replicas}
	if _, err = m.runRemoteOperation(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if patches.Load() != 1 {
		t.Fatal("action not applied")
	}
	r.Target.UID = "old-workload"
	if _, err = m.runRemoteOperation(context.Background(), r); err == nil || patches.Load() != 1 {
		t.Fatal("stale workload mutated")
	}
}

func TestM4KubernetesNonInteractiveExecUsesBoundedV5Stream(t *testing.T) {
	m3Home(t)
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/exec") {
			if r.URL.Query().Get("tty") == "true" || r.URL.Query().Get("stdin") == "true" || r.URL.Query().Get("stderr") != "true" {
				t.Error("runtime exec requested interactive terminal")
			}
			if got := r.URL.Query()["command"]; len(got) != 2 || got[0] != "echo" || got[1] != "bounded" {
				t.Error("argv changed")
			}
			ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"v5.channel.k8s.io"}})
			if err != nil {
				t.Error(err)
				return
			}
			defer ws.CloseNow()
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			for i := 0; i < 5; i++ {
				if err := ws.Write(ctx, websocket.MessageBinary, append([]byte{1}, []byte(strings.Repeat("x", 32768))...)); err != nil {
					t.Error(err)
					return
				}
			}
			_ = ws.Write(ctx, websocket.MessageBinary, []byte{2, 'e', 'r', 'r'})
			status, _ := json.Marshal(metav1.Status{Status: metav1.StatusFailure, Reason: "NonZeroExitCode", Details: &metav1.StatusDetails{Causes: []metav1.StatusCause{{Type: "ExitCode", Message: "9"}}}})
			_ = ws.Write(ctx, websocket.MessageBinary, append([]byte{3}, status...))
			_ = ws.Close(websocket.StatusNormalClosure, "Command completed")
			return
		}
		writeKubeJSON(w, &corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "app", UID: "uid-pod"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}})
	})
	m := newRemoteManager(context.Background(), nil)
	raw, err := m.runRemoteOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_exec", Pod: &RemotePodTarget{Namespace: "app", PodName: "pod"}, Argv: []string{"echo", "bounded"}, TimeoutSeconds: 5})
	if err != nil {
		t.Fatal(err)
	}
	var result boundedRemoteResult
	if json.Unmarshal(raw, &result) != nil || result.ExitCode != 9 || !result.Truncated || len(result.Output) != deviceOutputLimit {
		t.Fatal("noninteractive Kubernetes exec lost exit status or output bounds")
	}
}
