package platform

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestRemoteFixtureServe is an explicitly enabled network peer for cross-repo
// process tests. It cannot start through the production Node command.
func TestRemoteFixtureServe(t *testing.T) {
	dir := os.Getenv("AI_BUILDER_REMOTE_FIXTURE_DIR")
	if dir == "" {
		t.Skip("explicit private fixture directory required")
	}
	if !filepath.IsAbs(dir) {
		t.Fatal("fixture directory must be absolute")
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		t.Fatal("fixture directory must already exist and not be a symlink")
	}
	sshPeer := newFakeRemoteSSH(t)
	var executions atomic.Int32
	resize := make(chan string, 32)
	fixtureStop := make(chan struct{})
	defer close(fixtureStop)
	go func() {
		for {
			select {
			case <-resize:
			case <-sshPeer.sizes:
			case <-fixtureStop:
				return
			}
		}
	}()
	streamHandler := fakeExecHandler(t, &executions, resize)
	var stateMu sync.Mutex
	version := int64(1)
	replicas := int32(1)
	annotations := map[string]any{}
	deployment := func() map[string]any {
		return map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": "web", "namespace": "test", "uid": "deployment-test", "resourceVersion": strconv.FormatInt(version, 10)}, "spec": map[string]any{"replicas": replicas, "selector": map[string]any{"matchLabels": map[string]any{"app": "fixture"}}, "template": map[string]any{"metadata": map[string]any{"annotations": annotations}}}, "status": map[string]any{"readyReplicas": replicas, "availableReplicas": replicas}}
	}
	grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/pods/pod") {
			streamHandler(w, r)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/namespaces") {
			writeKubeJSON(w, map[string]any{"apiVersion": "v1", "kind": "NamespaceList", "items": []any{map[string]any{"metadata": map[string]any{"name": "test", "uid": "namespace-test", "resourceVersion": "1"}}}})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/pods") {
			writeKubeJSON(w, map[string]any{"apiVersion": "v1", "kind": "PodList", "items": []any{map[string]any{"metadata": map[string]any{"name": "pod", "namespace": "test", "uid": "pod-uid", "resourceVersion": "1", "labels": map[string]any{"app": "fixture"}, "ownerReferences": []any{map[string]any{"kind": "Deployment", "name": "web", "uid": "deployment-test"}}}, "spec": map[string]any{"containers": []any{map[string]any{"name": "main", "image": "fixture-only"}}}, "status": map[string]any{"phase": "Running", "containerStatuses": []any{map[string]any{"name": "main", "ready": true, "state": map[string]any{"running": map[string]any{}}}}}}}})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/deployments/web") {
			stateMu.Lock()
			defer stateMu.Unlock()
			if r.Method == http.MethodPatch {
				var patch []struct {
					Op    string          `json:"op"`
					Path  string          `json:"path"`
					Value json.RawMessage `json:"value"`
				}
				if json.NewDecoder(r.Body).Decode(&patch) != nil || len(patch) != 3 {
					kubeStatus(w, 422, metav1.StatusReasonInvalid)
					return
				}
				var uid, rv string
				_ = json.Unmarshal(patch[0].Value, &uid)
				_ = json.Unmarshal(patch[1].Value, &rv)
				if patch[0].Op != "test" || patch[0].Path != "/metadata/uid" || uid != "deployment-test" || patch[1].Op != "test" || patch[1].Path != "/metadata/resourceVersion" || rv != strconv.FormatInt(version, 10) {
					kubeStatus(w, 409, metav1.StatusReasonConflict)
					return
				}
				switch patch[2].Path {
				case "/spec/replicas":
					var value int32
					if json.Unmarshal(patch[2].Value, &value) != nil || value < 0 || value > 1000 {
						kubeStatus(w, 422, metav1.StatusReasonInvalid)
						return
					}
					replicas = value
				case "/spec/template/metadata/annotations":
					if json.Unmarshal(patch[2].Value, &annotations) != nil {
						kubeStatus(w, 422, metav1.StatusReasonInvalid)
						return
					}
				case "/spec/template/metadata/annotations/kubectl.kubernetes.io~1restartedAt":
					var value string
					_ = json.Unmarshal(patch[2].Value, &value)
					annotations["kubectl.kubernetes.io/restartedAt"] = value
				default:
					kubeStatus(w, 422, metav1.StatusReasonInvalid)
					return
				}
				version++
			}
			writeKubeJSON(w, deployment())
			return
		}
		if strings.HasSuffix(r.URL.Path, "/deployments") {
			stateMu.Lock()
			defer stateMu.Unlock()
			writeKubeJSON(w, map[string]any{"apiVersion": "apps/v1", "kind": "DeploymentList", "items": []any{deployment()}})
			return
		}
		for path, kind := range map[string]string{"deployments": "DeploymentList", "statefulsets": "StatefulSetList", "daemonsets": "DaemonSetList", "jobs": "JobList", "cronjobs": "CronJobList", "services": "ServiceList", "nodes": "NodeList"} {
			if strings.HasSuffix(r.URL.Path, "/"+path) {
				api := "apps/v1"
				if path == "jobs" || path == "cronjobs" {
					api = "batch/v1"
				}
				if path == "services" || path == "nodes" {
					api = "v1"
				}
				writeKubeJSON(w, map[string]any{"apiVersion": api, "kind": kind, "items": []any{}})
				return
			}
		}
		kubeStatus(w, 404, metav1.StatusReasonNotFound)
	})
	metadata := map[string]any{"ssh": sshPeer.grant(), "kubernetes": grant, "podTarget": RemotePodTarget{Namespace: "test", PodName: "pod", PodUID: "pod-uid", Container: "main"}, "workloadTarget": RemoteWorkloadTarget{Kind: "Deployment", Namespace: "test", Name: "web", UID: "deployment-test", ResourceVersion: "1"}, "stopFile": filepath.Join(dir, "stop")}
	raw, err := json.Marshal(metadata)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "peer.json")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err = protectPrivateFile(path); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if _, err = file.Write(raw); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if err = file.Sync(); err != nil {
		file.Close()
		t.Fatal(err)
	}
	file.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if _, err := os.Stat(filepath.Join(dir, "stop")); err == nil {
				return
			}
		case <-ctx.Done():
			t.Fatal("fixture stop deadline reached")
		}
	}
}
