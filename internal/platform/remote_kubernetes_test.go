package platform

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/httpstream"
)

func fakeKubeGrant(t *testing.T, handler http.HandlerFunc) (RemoteGrant, *httptest.Server) {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	config := fmt.Sprintf(`{"apiVersion":"v1","kind":"Config","clusters":[{"name":"fixture","cluster":{"server":%q,"certificate-authority-data":%q}}],"contexts":[{"name":"fixture","context":{"cluster":"fixture","user":"fixture"}}],"users":[{"name":"fixture","user":{"token":"synthetic-only-token"}}]}`, server.URL, base64.StdEncoding.EncodeToString(ca))
	return RemoteGrant{Endpoint: server.URL, Context: "fixture", Credential: RemoteCredential{Type: "kubeconfig", Secret: config}}, server
}
func writeKubeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func kubeStatus(w http.ResponseWriter, code int, reason metav1.StatusReason) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}, Status: "Failure", Reason: reason, Code: int32(code), Message: "synthetic denied"})
}

func TestRemoteKubeconfigRejectsActiveAndExternalConfiguration(t *testing.T) {
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unsafe config reached network") })
	var base map[string]any
	if json.Unmarshal([]byte(grant.Credential.Secret), &base) != nil {
		t.Fatal("fixture")
	}
	for _, test := range []struct {
		name, section, key string
		value              any
	}{{"exec", "user", "exec", map[string]any{"apiVersion": "client.authentication.k8s.io/v1", "command": "never-execute"}}, {"provider", "user", "auth-provider", map[string]any{"name": "never-execute"}}, {"token-file", "user", "tokenFile", "C:/never-read"}, {"client-key", "user", "client-key", "/never-read"}, {"client-cert", "user", "client-certificate", "/never-read"}, {"ca", "cluster", "certificate-authority", "/never-read"}, {"proxy", "cluster", "proxy-url", "http://never-connect"}, {"skip-tls", "cluster", "insecure-skip-tls-verify", true}, {"impersonate", "user", "as", "another-user"}} {
		t.Run(test.name, func(t *testing.T) {
			var cfg map[string]any
			_ = json.Unmarshal([]byte(grant.Credential.Secret), &cfg)
			group := "users"
			if test.section == "cluster" {
				group = "clusters"
			}
			entry := cfg[group].([]any)[0].(map[string]any)[test.section].(map[string]any)
			entry[test.key] = test.value
			b, _ := json.Marshal(cfg)
			g := grant
			g.Credential.Secret = string(b)
			if _, err := kubeRESTConfig(g); err == nil {
				t.Fatal("unsafe kubeconfig accepted")
			}
		})
	}
	g := grant
	g.Context = ""
	if _, err := kubeRESTConfig(g); err == nil {
		t.Fatal("implicit current context accepted")
	}
	g = grant
	g.Endpoint = "https://different.example"
	if _, err := kubeRESTConfig(g); err == nil {
		t.Fatal("endpoint mismatch accepted")
	}
	g = grant
	g.Endpoint = "http://127.0.0.1"
	if _, err := kubeRESTConfig(g); err == nil {
		t.Fatal("non-TLS kube endpoint accepted")
	}
	cfg, err := kubeRESTConfig(grant)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HTTPS_PROXY", "http://invalid.example:99")
	proxy, err := cfg.Proxy(httptest.NewRequest(http.MethodGet, grant.Endpoint, nil))
	if err != nil || proxy != nil {
		t.Fatal("environment proxy enabled")
	}
}

func TestRemoteKubernetesPaginationCountsAndSanitizedContainers(t *testing.T) {
	var calls atomic.Int32
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer synthetic-only-token" {
			t.Error("missing selected credential")
		}
		if r.URL.Path != "/api/v1/namespaces/test/pods" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		list := corev1.PodList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"}, Items: []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "test", UID: types.UID("pod-uid"), ResourceVersion: "9", Annotations: map[string]string{"secret-fixture": "must-not-leak"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ready"}, {Name: "pending"}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "ready", Ready: true, RestartCount: 2, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}}}}
		if r.URL.Query().Get("continue") == "" {
			list.Continue = "page-two"
		}
		writeKubeJSON(w, list)
	})
	r := RemoteRequest{RemoteGrant: grant, Kind: "pods", Namespace: "test", Limit: 1}
	b, err := runKubernetesOperation(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	var first RemoteQueryResult
	_ = json.Unmarshal(b, &first)
	if !first.Partial || first.NextContinue == "" || first.Counts != nil {
		t.Fatalf("misleading page totals: %s", b)
	}
	if strings.Contains(string(b), "must-not-leak") {
		t.Fatal("raw metadata leaked")
	}
	if first.Pods[0].TotalContainers != 2 || first.Pods[0].ReadyContainers != 1 || first.Pods[0].Containers[1].State != "unknown" {
		t.Fatalf("wrong container state %s", b)
	}
	r.ContinueToken = first.NextContinue
	b, err = runKubernetesOperation(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	var last RemoteQueryResult
	_ = json.Unmarshal(b, &last)
	if !last.Partial || last.Counts != nil {
		t.Fatal("last page misrepresented as total")
	}
	r.Namespace = "other"
	if _, err = runKubernetesOperation(context.Background(), r); errorEnvelope(err).ErrorCode != "INVALID_TARGET" {
		t.Fatal("cursor crossed namespace")
	}
	if calls.Load() != 2 {
		t.Fatal("invalid cursor reached API")
	}
}

func TestRemoteKubernetesActionsUIDResourceVersionAndZeroConfirmation(t *testing.T) {
	var patches atomic.Int32
	var wrongUID atomic.Bool
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		uid := "workload-uid"
		if wrongUID.Load() {
			uid = "replacement"
		}
		if r.Method == http.MethodPatch {
			patches.Add(1)
			var patch []map[string]any
			_ = json.NewDecoder(r.Body).Decode(&patch)
			if len(patch) < 3 || patch[0]["path"] != "/metadata/uid" || patch[0]["value"] != "workload-uid" || patch[1]["path"] != "/metadata/resourceVersion" || patch[1]["value"] != "7" {
				t.Errorf("write missing identity tests: %+v", patch)
			}
			writeKubeJSON(w, map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": "web", "namespace": "test", "uid": uid, "resourceVersion": "8"}})
			return
		}
		writeKubeJSON(w, map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": "web", "namespace": "test", "uid": uid, "resourceVersion": "7"}, "spec": map[string]any{"replicas": 1, "template": map[string]any{"metadata": map[string]any{}}}})
	})
	zero := int32(0)
	r := RemoteRequest{RemoteGrant: grant, Kind: "action", Action: "scale", Target: &RemoteWorkloadTarget{Kind: "Deployment", Namespace: "test", Name: "web", UID: "workload-uid", ResourceVersion: "7"}, Replicas: &zero}
	if _, err := runKubernetesOperation(context.Background(), r); err == nil {
		t.Fatal("zero scaled without explicit confirmation")
	}
	r.ConfirmScaleToZero = true
	b, err := runKubernetesOperation(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	var result RemoteActionResult
	_ = json.Unmarshal(b, &result)
	if !result.Accepted || result.Target.ResourceVersion != "8" {
		t.Fatalf("wrong write receipt %s", b)
	}
	wrongUID.Store(true)
	if _, err = runKubernetesOperation(context.Background(), r); errorEnvelope(err).ErrorCode != "TARGET_REPLACED" {
		t.Fatalf("wrong replacement outcome %v", err)
	}
	if patches.Load() != 1 {
		t.Fatal("replacement target mutated")
	}
	wrongUID.Store(false)
	r.Target.ResourceVersion = "old"
	if _, err = runKubernetesOperation(context.Background(), r); errorEnvelope(err).ErrorCode != "KUBERNETES_CONFLICT" {
		t.Fatalf("wrong CAS outcome %v", err)
	}
}

func TestRemoteKubernetesRBACRedirectAndPodBinding(t *testing.T) {
	var redirected atomic.Int32
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			kubeStatus(w, 403, metav1.StatusReasonForbidden)
		case "/api/v1/namespaces":
			http.Redirect(w, r, "/credential-sink", http.StatusTemporaryRedirect)
		case "/credential-sink":
			redirected.Add(1)
		case "/api/v1/namespaces/test/pods/pod":
			writeKubeJSON(w, corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: types.UID("new-uid")}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}})
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	})
	_, err := runKubernetesOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "nodes"})
	if errorEnvelope(err).ErrorCode != "KUBERNETES_FORBIDDEN" {
		t.Fatalf("RBAC was not explicit: %v", err)
	}
	_, err = runKubernetesOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "namespaces"})
	if err == nil || redirected.Load() != 0 {
		t.Fatal("Kubernetes request followed redirect")
	}
	k, err := newRemoteKube(grant)
	if err != nil {
		t.Fatal(err)
	}
	err = k.verifyPod(context.Background(), &RemotePodTarget{Namespace: "test", PodName: "pod", PodUID: "old-uid", Container: "main"})
	if errorEnvelope(err).ErrorCode != "TARGET_REPLACED" {
		t.Fatal("Pod replacement accepted")
	}
	for _, status := range []string{"403 Forbidden", "401 Unauthorized", "500 Internal Server Error", "302 Found"} {
		err := &httpstream.UpgradeFailureError{Cause: fmt.Errorf("websocket bad handshake (%s)", status)}
		if allowKubeExecFallback(err) {
			t.Fatalf("unsafe fallback for %s", status)
		}
	}
	if !allowKubeExecFallback(&httpstream.UpgradeFailureError{Cause: fmt.Errorf("websocket bad handshake (426 Upgrade Required)")}) {
		t.Fatal("negotiation fallback unavailable")
	}
}

func TestRemoteKubernetesWriteLostReceiptIsUnknownAndNotRetried(t *testing.T) {
	var writes atomic.Int32
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch {
			writes.Add(1)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		writeKubeJSON(w, map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": "web", "namespace": "test", "uid": "workload-uid", "resourceVersion": "7"}, "spec": map[string]any{"replicas": 1, "template": map[string]any{"metadata": map[string]any{}}}})
	})
	replicas := int32(2)
	_, err := runKubernetesOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "action", Action: "scale", Replicas: &replicas, Target: &RemoteWorkloadTarget{Kind: "Deployment", Namespace: "test", Name: "web", UID: "workload-uid", ResourceVersion: "7"}})
	if errorEnvelope(err).ErrorCode != "MUTATION_UNKNOWN" || writes.Load() != 1 {
		t.Fatalf("uncertain write replayed or misreported: %v, writes=%d", err, writes.Load())
	}
}

func TestRemoteKubernetesCountsOnlyDescribeCompleteOverview(t *testing.T) {
	var paginated atomic.Bool
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pods") {
			list := corev1.PodList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"}, Items: []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: types.UID("pod-uid")}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "main", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}}}}
			if paginated.Load() {
				list.Continue = "more-pods"
			}
			writeKubeJSON(w, list)
			return
		}
		for path, kind := range map[string]string{"deployments": "DeploymentList", "statefulsets": "StatefulSetList", "daemonsets": "DaemonSetList", "jobs": "JobList", "cronjobs": "CronJobList"} {
			if strings.HasSuffix(r.URL.Path, "/"+path) {
				api := "apps/v1"
				if path == "jobs" || path == "cronjobs" {
					api = "batch/v1"
				}
				writeKubeJSON(w, map[string]any{"apiVersion": api, "kind": kind, "items": []any{}})
				return
			}
		}
		t.Errorf("unexpected overview query %s", r.URL.Path)
	})
	for _, partial := range []bool{false, true} {
		paginated.Store(partial)
		raw, err := runKubernetesOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "overview", Namespace: "test"})
		if err != nil {
			t.Fatal(err)
		}
		var result RemoteQueryResult
		_ = json.Unmarshal(raw, &result)
		if result.Partial != partial {
			t.Fatalf("wrong completeness %s", raw)
		}
		if partial && result.Counts != nil {
			t.Fatal("partial sample had global totals")
		}
		if !partial && (result.Counts == nil || result.Counts.Pods != 1 || result.Counts.TotalContainers != 1 || result.Counts.RunningContainers != 1 || result.Counts.ReadyContainers != 1) {
			t.Fatalf("wrong actual totals %s", raw)
		}
	}
	paginated.Store(false)
	raw, err := runKubernetesOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "pods", Namespace: "test"})
	if err != nil {
		t.Fatal(err)
	}
	var result RemoteQueryResult
	_ = json.Unmarshal(raw, &result)
	if result.Counts != nil {
		t.Fatal("Pod-only result invented missing workload total")
	}
}

func TestRemoteKubernetesMetadataBudgetIsDecompressedAndClosesAtProbe(t *testing.T) {
	// A tiny compressed response must not bypass the decompressed byte budget.
	payload := []byte(`{"apiVersion":"v1","kind":"NodeList","items":[],"padding":"` + strings.Repeat("x", remoteMetadataLimit) + `"}`)
	var compressed bytes.Buffer
	zip := gzip.NewWriter(&compressed)
	_, _ = zip.Write(payload)
	_ = zip.Close()
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(compressed.Bytes())
	})
	_, err := runKubernetesOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "nodes", Limit: 1})
	if errorEnvelope(err).ErrorCode != "RESULT_TOO_LARGE" {
		t.Fatalf("decompressed metadata escaped budget: %v", err)
	}
	k, err := newRemoteKube(grant)
	if err != nil {
		t.Fatal(err)
	}
	err = k.verifyPod(context.Background(), &RemotePodTarget{Namespace: "test", PodName: "pod", PodUID: "pod-uid", Container: "main"})
	if errorEnvelope(err).ErrorCode != "RESULT_TOO_LARGE" {
		t.Fatalf("Pod preflight escaped metadata budget: %v", err)
	}
	reader := &metadataProbeReader{remaining: remoteMetadataLimit * 2}
	transport := remoteMetadataTransport{next: remoteRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: reader, Header: http.Header{}}, nil
	})}
	_, err = transport.RoundTrip(httptest.NewRequest(http.MethodGet, "https://fixture.invalid", nil))
	if errorEnvelope(err).ErrorCode != "RESULT_TOO_LARGE" || reader.read != remoteMetadataLimit+1 || !reader.closed {
		t.Fatalf("budget did not stop at probe and close: read=%d closed=%v err=%v", reader.read, reader.closed, err)
	}
}

type metadataProbeReader struct {
	remaining, read int
	closed          bool
}

func (r *metadataProbeReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.remaining)
	r.remaining -= n
	r.read += n
	return n, nil
}
func (r *metadataProbeReader) Close() error { r.closed = true; return nil }

func TestRemoteKubernetesOversizeWriteReceiptRemainsUnknown(t *testing.T) {
	var writes atomic.Int32
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch {
			writes.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"padding":"`+strings.Repeat("x", remoteMetadataLimit)+`"}`)
			return
		}
		writeKubeJSON(w, map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": "web", "namespace": "test", "uid": "workload-uid", "resourceVersion": "7"}, "spec": map[string]any{"replicas": 1, "template": map[string]any{"metadata": map[string]any{}}}})
	})
	replicas := int32(2)
	_, err := runKubernetesOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "action", Action: "scale", Replicas: &replicas, Target: &RemoteWorkloadTarget{Kind: "Deployment", Namespace: "test", Name: "web", UID: "workload-uid", ResourceVersion: "7"}})
	if errorEnvelope(err).ErrorCode != "MUTATION_UNKNOWN" || writes.Load() != 1 {
		t.Fatalf("oversized write receipt was replayed or reported as known failure: attempts=%d err=%v", writes.Load(), err)
	}
}
