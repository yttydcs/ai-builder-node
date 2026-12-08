package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
)

// A real HTTPS REST server, rather than a client-go fake, exercises TLS,
// serialization, authentication, ownership checks and relay transport.
type clusterKubeAPI struct {
	mu                        sync.Mutex
	objects                   map[string]json.RawMessage
	created, updated, deleted map[string]int
}

func newClusterKubeAPI() *clusterKubeAPI {
	return &clusterKubeAPI{objects: map[string]json.RawMessage{}, created: map[string]int{}, updated: map[string]int{}, deleted: map[string]int{}}
}

func (k *clusterKubeAPI) serve(w http.ResponseWriter, r *http.Request) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer synthetic-only-token" {
		kubeStatus(w, 401, metav1.StatusReasonUnauthorized)
		return
	}
	key := r.URL.Path
	parts := strings.Split(strings.Trim(key, "/"), "/")
	kind := ""
	apiVersion := "v1"
	if len(parts) == 3 || len(parts) == 4 && parts[2] == "namespaces" {
		kind = "Namespace"
	} else if len(parts) >= 5 && parts[0] == "api" {
		switch parts[4] {
		case "pods":
			kind = "Pod"
		case "secrets":
			kind = "Secret"
		case "persistentvolumeclaims":
			kind = "PersistentVolumeClaim"
		}
	} else if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "apps" {
		apiVersion = "apps/v1"
		if parts[5] == "deployments" {
			kind = "Deployment"
		}
	}
	switch r.Method {
	case "GET":
		if b, ok := k.objects[key]; ok {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
			return
		}
		kubeStatus(w, 404, metav1.StatusReasonNotFound)
	case "POST", "PUT":
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			kubeStatus(w, 400, metav1.StatusReasonBadRequest)
			return
		}
		if strings.Contains(r.Header.Get("Content-Type"), "protobuf") {
			obj, _, err := scheme.Codecs.UniversalDeserializer().Decode(raw, nil, nil)
			if err != nil {
				kubeStatus(w, 400, metav1.StatusReasonBadRequest)
				return
			}
			raw, _ = json.Marshal(obj)
		}
		var value map[string]any
		if json.Unmarshal(raw, &value) != nil {
			kubeStatus(w, 400, metav1.StatusReasonBadRequest)
			return
		}
		meta := value["metadata"].(map[string]any)
		name := meta["name"].(string)
		if r.Method == "POST" {
			key += "/" + name
			if _, ok := k.objects[key]; ok {
				kubeStatus(w, 409, metav1.StatusReasonAlreadyExists)
				return
			}
			k.created[kind]++
		} else {
			k.updated[kind]++
		}
		meta["uid"] = name + "-uid"
		meta["resourceVersion"] = "1"
		value["kind"] = kind
		value["apiVersion"] = apiVersion
		if kind == "Pod" {
			value["status"] = map[string]any{"phase": "Pending"}
		} else if kind == "Deployment" {
			value["status"] = map[string]any{"readyReplicas": 1, "availableReplicas": 1}
		}
		raw, _ = json.Marshal(value)
		k.objects[key] = raw
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	case "DELETE":
		if _, ok := k.objects[key]; !ok {
			kubeStatus(w, 404, metav1.StatusReasonNotFound)
			return
		}
		delete(k.objects, key)
		k.deleted[kind]++
		writeKubeJSON(w, &metav1.Status{Status: "Success", Code: 200})
	default:
		kubeStatus(w, 405, metav1.StatusReasonMethodNotAllowed)
	}
}

func (k *clusterKubeAPI) workers() []corev1.Secret {
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []corev1.Secret
	for key, raw := range k.objects {
		if strings.Contains(key, "/secrets/") {
			var s corev1.Secret
			_ = json.Unmarshal(raw, &s)
			out = append(out, s)
		}
	}
	return out
}

func TestRemoteKubernetesClusterResources(t *testing.T) {
	api := newClusterKubeAPI()
	grant, _ := fakeKubeGrant(t, api.serve)
	spec := &RemoteClusterPodSpec{
		ClusterMachineID: "machine_test",
		WorkerID:         "w-test",
		PodName:          "aib-worker-w-test",
		Namespace:        "agents",
		Image:            "worker:fixture",
		ImagePullPolicy:  "IfNotPresent",
		ControllerURL:    "http://controller.invalid:24000",
		Env:              map[string]string{"DEPLOY_STAGE": "staging", "CUSTOM_TOKEN": "resolved-val"},
		EnrollmentToken:  "enroll_synthetic",
		WorkspaceStorage: "pvc",
		StorageClassName: "fast",
		StorageSizeGiB:   20,
		SharedWorkspace:  true,
	}
	request := RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_cluster_ensure_pod", ClusterPod: spec}
	for i := 0; i < 2; i++ {
		if _, err := runKubernetesClusterOperation(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	api.mu.Lock()
	var pod corev1.Pod
	_ = json.Unmarshal(api.objects["/api/v1/namespaces/agents/pods/"+spec.PodName], &pod)
	var secret corev1.Secret
	_ = json.Unmarshal(api.objects["/api/v1/namespaces/agents/secrets/"+spec.PodName+"-env"], &secret)
	var pvc corev1.PersistentVolumeClaim
	_ = json.Unmarshal(api.objects["/api/v1/namespaces/agents/persistentvolumeclaims/aib-ws-machine-test"], &pvc)
	if api.created["Pod"] != 1 || api.created["Secret"] != 1 || api.created["PersistentVolumeClaim"] != 1 {
		t.Errorf("non-idempotent creates: %v", api.created)
	}
	api.mu.Unlock()
	envFrom := pod.Spec.Containers[0].EnvFrom
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever ||
		*pod.Spec.SecurityContext.RunAsUser != 10001 ||
		len(envFrom) != 2 ||
		envFrom[0].ConfigMapRef == nil ||
		envFrom[0].ConfigMapRef.Name != clusterEnvConfigMapName ||
		envFrom[0].ConfigMapRef.Optional == nil || !*envFrom[0].ConfigMapRef.Optional ||
		envFrom[1].SecretRef == nil ||
		envFrom[1].SecretRef.Name != secret.Name ||
		string(secret.Data["AI_BUILDER_ENROLLMENT_TOKEN"]) != spec.EnrollmentToken ||
		string(secret.Data["CUSTOM_TOKEN"]) != "resolved-val" ||
		len(secret.OwnerReferences) != 1 ||
		secret.OwnerReferences[0].UID != pod.UID {
		t.Fatal("worker isolation/environment/Secret lifecycle incorrect")
	}
	if pvc.Spec.AccessModes[0] != corev1.ReadWriteMany || pvc.Spec.Resources.Requests.Storage().Value() != 20<<30 || *pvc.Spec.StorageClassName != "fast" {
		t.Fatal("PVC configuration")
	}

	badSpec := *spec
	badSpec.Env = map[string]string{"AI_BUILDER_CONTROLLER_URL": "http://evil"}
	if _, err := runKubernetesClusterOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_cluster_ensure_pod", ClusterPod: &badSpec}); err == nil {
		t.Fatal("expected reserved AI_BUILDER_ env key to be rejected")
	}

	request.Kind = "kubernetes_cluster_delete_pod"
	if _, err := runKubernetesClusterOperation(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if api.deleted["Pod"] != 1 || api.deleted["Secret"] != 1 || len(api.objects) != 2 {
		t.Fatalf("Pod/Secret cleanup or PVC retention: %v %d", api.deleted, len(api.objects))
	}
}

func TestRemoteKubernetesClusterSharedRWOPVCPodAffinity(t *testing.T) {
	api := newClusterKubeAPI()
	grant, _ := fakeKubeGrant(t, api.serve)
	spec := &RemoteClusterPodSpec{
		ClusterMachineID:           "machine_rwo_test",
		WorkerID:                   "w-rwo-1",
		PodName:                    "aib-worker-w-rwo-1",
		Namespace:                  "agents",
		Image:                      "worker:fixture",
		ImagePullPolicy:            "IfNotPresent",
		ControllerURL:              "http://controller.invalid:24000",
		EnrollmentToken:            "enroll_synthetic",
		WorkspaceStorage:           "pvc",
		WorkspaceStorageAccessMode: "rwo",
		StorageSizeGiB:             40,
		SharedWorkspace:            true,
	}
	if _, err := runKubernetesClusterOperation(context.Background(), RemoteRequest{
		RemoteGrant: grant,
		Kind:        "kubernetes_cluster_ensure_pod",
		ClusterPod:  spec,
	}); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	var pod corev1.Pod
	_ = json.Unmarshal(api.objects["/api/v1/namespaces/agents/pods/"+spec.PodName], &pod)
	var pvc corev1.PersistentVolumeClaim
	_ = json.Unmarshal(api.objects["/api/v1/namespaces/agents/persistentvolumeclaims/aib-ws-machine-rwo-test"], &pvc)
	api.mu.Unlock()

	if len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce {
		t.Fatalf("expected ReadWriteOnce PVC, got %v", pvc.Spec.AccessModes)
	}
	pvcTag := pod.Labels["aib.io/workspace-pvc"]
	if pvcTag == "" {
		t.Fatal("expected aib.io/workspace-pvc label on RWO Worker Pod")
	}
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.PodAffinity == nil {
		t.Fatal("expected PodAffinity for shared RWO PVC")
	}
	if len(pod.Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 0 {
		t.Fatal("required PodAffinity deadlocks first Pod scheduling when no matching Pod exists yet")
	}
	pref := pod.Spec.Affinity.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution
	if len(pref) != 1 || pref[0].Weight != 100 || pref[0].PodAffinityTerm.TopologyKey != "kubernetes.io/hostname" || pref[0].PodAffinityTerm.LabelSelector.MatchLabels["aib.io/workspace-pvc"] != pvcTag {
		t.Fatalf("unexpected preferred PodAffinity: %+v", pref)
	}
}

func TestRemoteKubernetesClusterReplacesPendingManagedRWXPVCWithRWO(t *testing.T) {
	api := newClusterKubeAPI()
	grant, _ := fakeKubeGrant(t, api.serve)
	// Seed an unbound Pending RWX PVC owned by this cluster machine.
	pvcKey := "/api/v1/namespaces/agents/persistentvolumeclaims/aib-ws-machine-migrate"
	api.objects[pvcKey] = json.RawMessage(`{
		"apiVersion":"v1","kind":"PersistentVolumeClaim",
		"metadata":{"name":"aib-ws-machine-migrate","uid":"old-rwx-uid","labels":{"app.kubernetes.io/managed-by":"ai-builder","aib.io/cluster-machine-id":"machine_migrate"}},
		"spec":{"accessModes":["ReadWriteMany"],"resources":{"requests":{"storage":"40Gi"}}},
		"status":{"phase":"Pending"}
	}`)
	spec := &RemoteClusterPodSpec{
		ClusterMachineID:           "machine_migrate",
		WorkerID:                   "w-mig-1",
		PodName:                    "aib-worker-w-mig-1",
		Namespace:                  "agents",
		Image:                      "worker:fixture",
		ImagePullPolicy:            "IfNotPresent",
		ControllerURL:              "http://controller.invalid:24000",
		EnrollmentToken:            "enroll_synthetic",
		WorkspaceStorage:           "pvc",
		WorkspaceStorageAccessMode: "rwo",
		StorageSizeGiB:             40,
		SharedWorkspace:            true,
	}
	if _, err := runKubernetesClusterOperation(context.Background(), RemoteRequest{
		RemoteGrant: grant,
		Kind:        "kubernetes_cluster_ensure_pod",
		ClusterPod:  spec,
	}); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	var pvc corev1.PersistentVolumeClaim
	_ = json.Unmarshal(api.objects[pvcKey], &pvc)
	deleted := api.deleted["PersistentVolumeClaim"]
	created := api.created["PersistentVolumeClaim"]
	api.mu.Unlock()
	if deleted != 1 || created != 1 {
		t.Fatalf("expected Pending RWX PVC to be replaced once, deleted=%d created=%d", deleted, created)
	}
	if len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce {
		t.Fatalf("expected recreated ReadWriteOnce PVC, got %v", pvc.Spec.AccessModes)
	}
}

func TestRemoteKubernetesNodeLifecycle(t *testing.T) {
	api := newClusterKubeAPI()
	grant, _ := fakeKubeGrant(t, api.serve)
	nodeSpec := &RemoteClusterNodeSpec{
		MachineID:        "machine_abcdef1234567890",
		WorkloadName:     "aib-node-abcdef1234567890",
		Namespace:        "agents",
		Image:            "worker:v1",
		ImagePullPolicy:  "IfNotPresent",
		ControllerURL:    "http://controller.invalid:24000",
		MachineName:      "NAS · 主力开发节点",
		Capacity:         6,
		EnrollmentToken:  "enroll_initial",
		StorageClassName: "local-path",
		StorageSizeGiB:   30,
		Env:              map[string]string{"MY_VAR": "v1"},
		ConfigGeneration: "gen-1",
	}
	req := RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_node_ensure", ClusterNode: nodeSpec}
	for i := 0; i < 2; i++ {
		if _, err := runKubernetesNodeOperation(context.Background(), req); err != nil {
			t.Fatal(err)
		}
	}
	api.mu.Lock()
	var dep appsv1.Deployment
	_ = json.Unmarshal(api.objects["/apis/apps/v1/namespaces/agents/deployments/"+nodeSpec.WorkloadName], &dep)
	var secret corev1.Secret
	_ = json.Unmarshal(api.objects["/api/v1/namespaces/agents/secrets/"+nodeSpec.WorkloadName+"-env"], &secret)
	var pvc corev1.PersistentVolumeClaim
	_ = json.Unmarshal(api.objects["/api/v1/namespaces/agents/persistentvolumeclaims/"+nodeSpec.WorkloadName+"-pvc"], &pvc)
	if api.created["Deployment"] != 1 || api.created["Secret"] != 1 || api.created["PersistentVolumeClaim"] != 1 {
		t.Fatalf("unexpected create counts: %v", api.created)
	}
	api.mu.Unlock()

	if dep.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType ||
		len(dep.Spec.Template.Spec.InitContainers) != 1 ||
		len(dep.Spec.Template.Spec.Containers) != 1 ||
		dep.Spec.Template.Spec.Containers[0].EnvFrom[0].ConfigMapRef.Name != clusterEnvConfigMapName ||
		string(secret.Data["AI_BUILDER_CAPACITY"]) != "6" ||
		string(secret.Data["MY_VAR"]) != "v1" ||
		pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce ||
		pvc.Spec.Resources.Requests.Storage().Value() != 30<<30 {
		t.Fatal("stateful K8s node Deployment/Secret/PVC spec mismatch")
	}

	// Update post-enrollment (no enrollment token, updated image + env + generation)
	nodeSpec.EnrollmentToken = ""
	nodeSpec.Image = "worker:v2"
	nodeSpec.Env = map[string]string{"MY_VAR": "v2"}
	nodeSpec.ConfigGeneration = "gen-2"
	if _, err := runKubernetesNodeOperation(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	dep = appsv1.Deployment{}
	_ = json.Unmarshal(api.objects["/apis/apps/v1/namespaces/agents/deployments/"+nodeSpec.WorkloadName], &dep)
	secret = corev1.Secret{}
	_ = json.Unmarshal(api.objects["/api/v1/namespaces/agents/secrets/"+nodeSpec.WorkloadName+"-env"], &secret)
	api.mu.Unlock()
	if dep.Spec.Template.Spec.Containers[0].Image != "worker:v2" || string(secret.Data["MY_VAR"]) != "v2" {
		t.Fatal("expected Deployment and Secret to update in place")
	}
	if _, hasEnroll := secret.Data["AI_BUILDER_ENROLLMENT_TOKEN"]; hasEnroll {
		t.Fatal("expected post-enrollment Secret update to clear one-time enrollment token")
	}

	// Delete without DeleteStorage retains PVC
	req.Kind = "kubernetes_node_delete"
	if _, err := runKubernetesNodeOperation(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	if api.deleted["Deployment"] != 1 || api.deleted["Secret"] != 1 || api.deleted["PersistentVolumeClaim"] != 0 {
		t.Fatalf("expected PVC retained when DeleteStorage=false, got deleted=%v", api.deleted)
	}
	api.mu.Unlock()

	// Delete with DeleteStorage=true removes PVC
	nodeSpec.DeleteStorage = true
	if _, err := runKubernetesNodeOperation(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if api.deleted["PersistentVolumeClaim"] != 1 {
		t.Fatalf("expected PVC deleted when DeleteStorage=true, got deleted=%v", api.deleted)
	}
}

func TestRemoteKubernetesClusterRejectsForeignObjects(t *testing.T) {
	api := newClusterKubeAPI()
	grant, _ := fakeKubeGrant(t, api.serve)
	spec := &RemoteClusterPodSpec{ClusterMachineID: "machine_test", WorkerID: "w-test", PodName: "aib-worker-w-test", Namespace: "agents"}
	api.objects["/api/v1/namespaces/agents/pods/"+spec.PodName] = json.RawMessage(fmt.Sprintf(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":%q,"uid":"foreign"}}`, spec.PodName))
	if _, err := runKubernetesClusterOperation(context.Background(), RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_cluster_delete_pod", ClusterPod: spec}); errorEnvelope(err).ErrorCode != "CLUSTER_OBJECT_CONFLICT" {
		t.Fatal(err)
	}
	if api.deleted["Pod"] != 0 {
		t.Fatal("foreign Pod deleted")
	}
}

func TestKubernetesDeleteWaitsForWorkerExit(t *testing.T) {
	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded, ""} {
		t.Run(string(phase), func(t *testing.T) {
			spec := &RemoteClusterPodSpec{ClusterMachineID: "machine_test", WorkerID: "worker-one", PodName: "aib-worker-worker-one", Namespace: "agents"}
			pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: spec.PodName, UID: "original", Labels: clusterPodLabels(spec)}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
			podPath := "/api/v1/namespaces/agents/pods/" + spec.PodName
			poll := make(chan struct{})
			stopped := make(chan struct{})
			var deleting, didPoll atomic.Bool
			grant, _ := fakeKubeGrant(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != podPath {
					kubeStatus(w, 404, metav1.StatusReasonNotFound)
					return
				}
				if r.Method == "DELETE" {
					deleting.Store(true)
					writeKubeJSON(w, &metav1.Status{Status: "Success", Code: 200})
					return
				}
				current := pod
				if deleting.Load() {
					if didPoll.CompareAndSwap(false, true) {
						close(poll)
					}
					select {
					case <-stopped:
						if phase == "" {
							kubeStatus(w, 404, metav1.StatusReasonNotFound)
							return
						}
						current.Status.Phase = phase
					default:
					}
				}
				writeKubeJSON(w, &current)
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() {
				raw, err := runKubernetesClusterOperation(ctx, RemoteRequest{RemoteGrant: grant, Kind: "kubernetes_cluster_delete_pod", ClusterPod: spec})
				if err == nil && !strings.Contains(string(raw), `"podStopped":true`) {
					err = fmt.Errorf("missing Pod exit receipt")
				}
				result <- err
			}()
			select {
			case <-poll:
			case err := <-result:
				t.Fatalf("delete returned before checking Pod exit: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-result:
				t.Fatalf("delete returned while the Pod was still running: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			close(stopped)
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		})
	}
}
