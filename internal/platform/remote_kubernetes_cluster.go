package platform

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	k8swait "k8s.io/apimachinery/pkg/util/wait"
)

const clusterEnvConfigMapName = "ai-builder-cluster-env"

var validClusterEnvKey = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

func validateClusterEnv(env map[string]string) error {
	if len(env) > 64 {
		return remoteInvalid("cluster environment variables")
	}
	for k, v := range env {
		if !validClusterEnvKey.MatchString(k) {
			return remoteInvalid("cluster environment variable key")
		}
		upper := strings.ToUpper(k)
		if strings.HasPrefix(upper, "AI_BUILDER_") || strings.HasPrefix(upper, "AIB_") {
			return remoteInvalid("reserved AI_BUILDER_ or AIB_ environment variable")
		}
		switch upper {
		case "HOME", "PATH", "USER", "LOGNAME", "PWD", "SHLVL", "_":
			return remoteInvalid("reserved system environment variable")
		}
		if len(v) > 4096 || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return remoteInvalid("cluster environment variable value")
		}
	}
	return nil
}

func clusterPodLabels(p *RemoteClusterPodSpec) map[string]string {
	return map[string]string{"app.kubernetes.io/managed-by": "ai-builder", "aib.io/cluster-machine-id": p.ClusterMachineID, "aib.io/worker-id": p.WorkerID}
}

func ownedClusterObject(meta metav1.ObjectMeta, p *RemoteClusterPodSpec) bool {
	for key, value := range clusterPodLabels(p) {
		if meta.Labels[key] != value {
			return false
		}
	}
	return true
}

func expectedNodeWorkloadName(machineID string) string {
	slug := strings.TrimPrefix(strings.ToLower(machineID), "machine_")
	slug = strings.ReplaceAll(slug, "_", "-")
	if len(slug) > 42 {
		slug = slug[:42]
	}
	slug = strings.Trim(slug, "-")
	if slug == "" {
		return ""
	}
	return "aib-node-" + slug
}

func clusterNodeLabels(n *RemoteClusterNodeSpec) map[string]string {
	return map[string]string{"app.kubernetes.io/managed-by": "ai-builder", "aib.io/node-machine-id": n.MachineID}
}

func ownedNodeObject(meta metav1.ObjectMeta, n *RemoteClusterNodeSpec) bool {
	for key, value := range clusterNodeLabels(n) {
		if meta.Labels[key] != value {
			return false
		}
	}
	return true
}

func validateClusterPod(p *RemoteClusterPodSpec, ensure bool) error {
	if p == nil || !safeID.MatchString(p.ClusterMachineID) || !safeID.MatchString(p.WorkerID) || len(validation.IsDNS1123Label(p.Namespace)) != 0 || p.PodName != "aib-worker-"+p.WorkerID || len(validation.IsDNS1123Label(p.PodName+"-env")) != 0 {
		return remoteInvalid("cluster Pod identity")
	}
	if !ensure {
		return nil
	}
	u, err := url.Parse(p.ControllerURL)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || u.Scheme != "http" && u.Scheme != "https" || len(p.Image) == 0 || len(p.Image) > 512 || strings.ContainsAny(p.Image, "\x00\r\n\t ") || !strings.HasPrefix(p.EnrollmentToken, "enroll_") || len(p.EnrollmentToken) > 128 {
		return remoteInvalid("cluster worker image, controller URL or enrollment")
	}
	if p.ImagePullPolicy != "Always" && p.ImagePullPolicy != "IfNotPresent" && p.ImagePullPolicy != "Never" || p.WorkspaceStorage != "platform" && p.WorkspaceStorage != "pvc" || p.WorkspaceStorage == "pvc" && (p.StorageSizeGiB < 0 || p.StorageSizeGiB > 1024 || p.ExistingPVCName == "" && p.StorageSizeGiB == 0) || p.StorageClassName != "" && len(validation.IsDNS1123Subdomain(p.StorageClassName)) != 0 {
		return remoteInvalid("cluster worker storage or image policy")
	}
	if p.WorkspaceStorageAccessMode != "" && p.WorkspaceStorageAccessMode != "rwo" && p.WorkspaceStorageAccessMode != "rwx" || p.ExistingPVCName != "" && len(validation.IsDNS1123Subdomain(p.ExistingPVCName)) != 0 || p.WorkspaceStorage != "pvc" && (p.WorkspaceStorageAccessMode != "" || p.ExistingPVCName != "") {
		return remoteInvalid("cluster PVC name or access mode")
	}
	return validateClusterEnv(p.Env)
}

func validateClusterNode(n *RemoteClusterNodeSpec, ensure bool) error {
	expected := ""
	if n != nil {
		expected = expectedNodeWorkloadName(n.MachineID)
	}
	if n == nil || !safeID.MatchString(n.MachineID) || expected == "" || n.WorkloadName != expected || len(validation.IsDNS1123Label(n.Namespace)) != 0 || len(validation.IsDNS1123Label(n.WorkloadName+"-pvc")) != 0 {
		return remoteInvalid("cluster Node identity")
	}
	if !ensure {
		return nil
	}
	u, err := url.Parse(n.ControllerURL)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || u.Scheme != "http" && u.Scheme != "https" || len(n.Image) == 0 || len(n.Image) > 512 || strings.ContainsAny(n.Image, "\x00\r\n\t ") {
		return remoteInvalid("cluster Node image or controller URL")
	}
	if n.EnrollmentToken != "" && (!strings.HasPrefix(n.EnrollmentToken, "enroll_") || len(n.EnrollmentToken) > 128) {
		return remoteInvalid("cluster Node enrollment")
	}
	if strings.TrimSpace(n.MachineName) == "" || len(n.MachineName) > 128 || strings.ContainsAny(n.MachineName, "\x00\r\n") || n.Capacity < 1 || n.Capacity > 64 {
		return remoteInvalid("cluster Node name or capacity")
	}
	if n.ImagePullPolicy != "Always" && n.ImagePullPolicy != "IfNotPresent" && n.ImagePullPolicy != "Never" || n.StorageSizeGiB < 1 || n.StorageSizeGiB > 1024 || n.StorageClassName != "" && len(validation.IsDNS1123Subdomain(n.StorageClassName)) != 0 || len(n.ConfigGeneration) > 128 {
		return remoteInvalid("cluster Node storage or image policy")
	}
	return validateClusterEnv(n.Env)
}

func secretMapsEqual(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !bytes.Equal(av, bv) {
			return false
		}
	}
	return true
}

func runKubernetesClusterOperation(ctx context.Context, r RemoteRequest) (json.RawMessage, error) {
	p := r.ClusterPod
	ensure := r.Kind == "kubernetes_cluster_ensure_pod"
	if err := validateClusterPod(p, ensure); err != nil {
		return nil, err
	}
	k, err := newRemoteKube(r.RemoteGrant)
	if err != nil {
		return nil, err
	}
	if !ensure {
		pods := k.core.Pods(p.Namespace)
		pod, err := pods.Get(ctx, p.PodName, metav1.GetOptions{})
		if err == nil {
			if !ownedClusterObject(pod.ObjectMeta, p) {
				return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Refusing to delete a Pod not owned by this worker")
			}
			uid := pod.UID
			if pod.DeletionTimestamp == nil {
				err = pods.Delete(ctx, p.PodName, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
			}
			if err == nil && pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
				err = k8swait.PollUntilContextCancel(ctx, 250*time.Millisecond, true, func(ctx context.Context) (bool, error) {
					current, err := pods.Get(ctx, p.PodName, metav1.GetOptions{})
					if apierrors.IsNotFound(err) {
						return true, nil
					}
					if err != nil {
						return false, err
					}
					return current.UID != uid || current.Status.Phase == corev1.PodFailed || current.Status.Phase == corev1.PodSucceeded, nil
				})
			}
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, kubeError(err, true)
		}
		secret, err := k.core.Secrets(p.Namespace).Get(ctx, p.PodName+"-env", metav1.GetOptions{})
		if err == nil {
			if !ownedClusterObject(secret.ObjectMeta, p) {
				return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Refusing to delete a Secret not owned by this worker")
			}
			uid := secret.UID
			err = k.core.Secrets(p.Namespace).Delete(ctx, secret.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, kubeError(err, true)
		}
		return json.Marshal(map[string]any{"deleted": true, "podStopped": true})
	}
	if p.Namespace != "default" {
		_, err = k.core.Namespaces().Get(ctx, p.Namespace, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			_, err = k.core.Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: p.Namespace}}, metav1.CreateOptions{})
		}
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return nil, kubeError(err, true)
		}
	}
	var affinity *corev1.Affinity
	podLabels := clusterPodLabels(p)
	workspace := corev1.Volume{Name: "workspace", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	if p.WorkspaceStorage == "pvc" {
		name := "aib-ws-" + strings.ReplaceAll(p.ClusterMachineID, "_", "-")
		external := p.ExistingPVCName != ""
		if external {
			name = p.ExistingPVCName
		}
		mode := corev1.ReadWriteOnce
		if p.WorkspaceStorageAccessMode == "rwx" || p.WorkspaceStorageAccessMode == "" && p.SharedWorkspace {
			mode = corev1.ReadWriteMany
		}
		claim, err := k.core.PersistentVolumeClaims(p.Namespace).Get(ctx, name, metav1.GetOptions{})
		if external && apierrors.IsNotFound(err) {
			return nil, remoteError("PVC_NOT_FOUND", "The specified existing workspace PVC does not exist")
		}
		if err == nil && !external &&
			claim.Labels["aib.io/cluster-machine-id"] == p.ClusterMachineID &&
			claim.Labels["app.kubernetes.io/managed-by"] == "ai-builder" &&
			claim.Status.Phase == corev1.ClaimPending &&
			claim.Spec.VolumeName == "" &&
			!slices.Contains(claim.Spec.AccessModes, mode) {
			// Replace an unbound managed PVC whose access mode cannot bind (e.g.
			// legacy RWX PVC on local-path when migrating to shared RWO).
			uid := claim.UID
			if delErr := k.core.PersistentVolumeClaims(p.Namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); delErr == nil || apierrors.IsNotFound(delErr) {
				claim, err = k.core.PersistentVolumeClaims(p.Namespace).Get(ctx, name, metav1.GetOptions{})
			} else if !apierrors.IsConflict(delErr) {
				return nil, kubeError(delErr, true)
			}
		}
		if apierrors.IsNotFound(err) {
			claim = &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app.kubernetes.io/managed-by": "ai-builder", "aib.io/cluster-machine-id": p.ClusterMachineID}}, Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{mode}, Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: *resource.NewQuantity(int64(p.StorageSizeGiB)<<30, resource.BinarySI)}}}}
			if p.StorageClassName != "" {
				claim.Spec.StorageClassName = &p.StorageClassName
			}
			claim, err = k.core.PersistentVolumeClaims(p.Namespace).Create(ctx, claim, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				claim, err = k.core.PersistentVolumeClaims(p.Namespace).Get(ctx, name, metav1.GetOptions{})
			}
		}
		if err != nil {
			return nil, kubeError(err, true)
		}
		if !external && (claim.Labels["aib.io/cluster-machine-id"] != p.ClusterMachineID || claim.Labels["app.kubernetes.io/managed-by"] != "ai-builder") {
			return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Workspace PVC belongs to another resource")
		}
		if p.WorkspaceStorageAccessMode != "" && !slices.Contains(claim.Spec.AccessModes, mode) && !(mode == corev1.ReadWriteOnce && slices.Contains(claim.Spec.AccessModes, corev1.ReadWriteMany)) {
			return nil, remoteError("PVC_ACCESS_MODE_MISMATCH", "The workspace PVC does not support the configured access mode")
		}
		if mode == corev1.ReadWriteOnce {
			// Prefer co-locating Workers on the host holding the RWO PVC; using
			// required PodAffinity deadlocks scheduling when zero Pods exist yet.
			hash := sha256.Sum256([]byte(name))
			selector := map[string]string{"aib.io/workspace-pvc": hex.EncodeToString(hash[:16])}
			for key, value := range selector {
				podLabels[key] = value
			}
			affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{Weight: 100, PodAffinityTerm: corev1.PodAffinityTerm{LabelSelector: &metav1.LabelSelector{MatchLabels: selector}, TopologyKey: "kubernetes.io/hostname"}}}}}
		}
		workspace.VolumeSource = corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: name}}
	}
	secretName := p.PodName + "-env"
	secret, err := k.core.Secrets(p.Namespace).Get(ctx, secretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		secretData := make(map[string][]byte, len(p.Env)+3)
		for envKey, envVal := range p.Env {
			secretData[envKey] = []byte(envVal)
		}
		secretData["AI_BUILDER_ENROLLMENT_TOKEN"] = []byte(p.EnrollmentToken)
		secretData["AI_BUILDER_CONTROLLER_URL"] = []byte(p.ControllerURL)
		secretData["AI_BUILDER_WORKER_NAME"] = []byte(p.PodName)
		if p.WorkspaceStorage == "platform" {
			// First-class workspaces on emptyDir must share their pinned Worker.
			secretData["AI_BUILDER_CAPACITY"] = []byte("4")
		}
		secret, err = k.core.Secrets(p.Namespace).Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secretName, Labels: clusterPodLabels(p)}, Type: corev1.SecretTypeOpaque, Data: secretData}, metav1.CreateOptions{})
	}
	if err != nil {
		return nil, kubeError(err, true)
	}
	if !ownedClusterObject(secret.ObjectMeta, p) || string(secret.Data["AI_BUILDER_ENROLLMENT_TOKEN"]) != p.EnrollmentToken {
		return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Worker Secret identity or enrollment differs")
	}
	pod, err := k.core.Pods(p.Namespace).Get(ctx, p.PodName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		uid := int64(10001)
		yes, no := true, false
		fsGroupPolicy := corev1.FSGroupChangeOnRootMismatch
		envFrom := []corev1.EnvFromSource{
			{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: clusterEnvConfigMapName}, Optional: &yes}},
			{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: secretName}}},
		}
		pod, err = k.core.Pods(p.Namespace).Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: p.PodName, Labels: podLabels}, Spec: corev1.PodSpec{Affinity: affinity, RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: &no, SecurityContext: &corev1.PodSecurityContext{RunAsNonRoot: &yes, RunAsUser: &uid, RunAsGroup: &uid, FSGroup: &uid, FSGroupChangePolicy: &fsGroupPolicy}, Containers: []corev1.Container{{Name: "worker", Image: p.Image, ImagePullPolicy: corev1.PullPolicy(p.ImagePullPolicy), EnvFrom: envFrom, VolumeMounts: []corev1.VolumeMount{{Name: "workspace", MountPath: "/workspace"}}}}, Volumes: []corev1.Volume{workspace}}}, metav1.CreateOptions{})
	}
	if err != nil {
		return nil, kubeError(err, true)
	}
	if !ownedClusterObject(pod.ObjectMeta, p) {
		return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Worker Pod identity differs")
	}
	if len(secret.OwnerReferences) == 0 {
		secret.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: pod.Name, UID: pod.UID}}
		if _, err = k.core.Secrets(p.Namespace).Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
			return nil, kubeError(err, true)
		}
	}
	return json.Marshal(map[string]any{"podName": pod.Name, "uid": pod.UID, "phase": pod.Status.Phase})
}

func runKubernetesNodeOperation(ctx context.Context, r RemoteRequest) (json.RawMessage, error) {
	n := r.ClusterNode
	ensure := r.Kind == "kubernetes_node_ensure"
	if err := validateClusterNode(n, ensure); err != nil {
		return nil, err
	}
	k, err := newRemoteKube(r.RemoteGrant)
	if err != nil {
		return nil, err
	}
	secretName := n.WorkloadName + "-env"
	pvcName := n.WorkloadName + "-pvc"
	if !ensure {
		dep, err := k.apps.Deployments(n.Namespace).Get(ctx, n.WorkloadName, metav1.GetOptions{})
		if err == nil {
			if !ownedNodeObject(dep.ObjectMeta, n) {
				return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Refusing to delete a Deployment not owned by this node")
			}
			uid := dep.UID
			fg := metav1.DeletePropagationForeground
			err = k.apps.Deployments(n.Namespace).Delete(ctx, n.WorkloadName, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}, PropagationPolicy: &fg})
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, kubeError(err, true)
		}
		secret, err := k.core.Secrets(n.Namespace).Get(ctx, secretName, metav1.GetOptions{})
		if err == nil {
			if !ownedNodeObject(secret.ObjectMeta, n) {
				return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Refusing to delete a Secret not owned by this node")
			}
			uid := secret.UID
			err = k.core.Secrets(n.Namespace).Delete(ctx, secretName, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, kubeError(err, true)
		}
		if n.DeleteStorage {
			claim, err := k.core.PersistentVolumeClaims(n.Namespace).Get(ctx, pvcName, metav1.GetOptions{})
			if err == nil {
				if !ownedNodeObject(claim.ObjectMeta, n) {
					return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Refusing to delete a PVC not owned by this node")
				}
				uid := claim.UID
				err = k.core.PersistentVolumeClaims(n.Namespace).Delete(ctx, pvcName, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
			}
			if err != nil && !apierrors.IsNotFound(err) {
				return nil, kubeError(err, true)
			}
		}
		return json.Marshal(map[string]any{"deleted": true})
	}
	if n.Namespace != "default" {
		_, err = k.core.Namespaces().Get(ctx, n.Namespace, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			_, err = k.core.Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: n.Namespace}}, metav1.CreateOptions{})
		}
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return nil, kubeError(err, true)
		}
	}
	labels := clusterNodeLabels(n)
	claim, err := k.core.PersistentVolumeClaims(n.Namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: pvcName, Labels: labels},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: *resource.NewQuantity(int64(n.StorageSizeGiB)<<30, resource.BinarySI)}},
			},
		}
		if n.StorageClassName != "" {
			pvc.Spec.StorageClassName = &n.StorageClassName
		}
		claim, err = k.core.PersistentVolumeClaims(n.Namespace).Create(ctx, pvc, metav1.CreateOptions{})
	}
	if err != nil {
		return nil, kubeError(err, true)
	}
	if !ownedNodeObject(claim.ObjectMeta, n) {
		return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Node PVC belongs to another resource")
	}

	desiredSecret := make(map[string][]byte, len(n.Env)+4)
	for k, v := range n.Env {
		desiredSecret[k] = []byte(v)
	}
	desiredSecret["AI_BUILDER_CONTROLLER_URL"] = []byte(n.ControllerURL)
	desiredSecret["AI_BUILDER_WORKER_NAME"] = []byte(n.MachineName)
	desiredSecret["AI_BUILDER_CAPACITY"] = []byte(strconv.Itoa(n.Capacity))
	if n.EnrollmentToken != "" {
		desiredSecret["AI_BUILDER_ENROLLMENT_TOKEN"] = []byte(n.EnrollmentToken)
	}

	secret, err := k.core.Secrets(n.Namespace).Get(ctx, secretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		secret, err = k.core.Secrets(n.Namespace).Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secretName, Labels: labels}, Type: corev1.SecretTypeOpaque, Data: desiredSecret}, metav1.CreateOptions{})
	} else if err == nil {
		if !ownedNodeObject(secret.ObjectMeta, n) {
			return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Node Secret belongs to another resource")
		}
		if !secretMapsEqual(secret.Data, desiredSecret) {
			secret.Data = desiredSecret
			secret, err = k.core.Secrets(n.Namespace).Update(ctx, secret, metav1.UpdateOptions{})
		}
	}
	if err != nil {
		return nil, kubeError(err, true)
	}

	replicas := int32(1)
	uid := int64(10001)
	yes, no := true, false
	fsGroupPolicy := corev1.FSGroupChangeOnRootMismatch
	envFrom := []corev1.EnvFromSource{
		{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: clusterEnvConfigMapName}, Optional: &yes}},
		{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: secretName}}},
	}
	annotations := map[string]string{}
	if n.ConfigGeneration != "" {
		annotations["aib.io/config-generation"] = n.ConfigGeneration
	}
	desiredSpec := appsv1.DeploymentSpec{
		Replicas: &replicas,
		Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
		Selector: &metav1.LabelSelector{MatchLabels: labels},
		Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: annotations},
			Spec: corev1.PodSpec{
				AutomountServiceAccountToken: &no,
				SecurityContext:              &corev1.PodSecurityContext{RunAsNonRoot: &yes, RunAsUser: &uid, RunAsGroup: &uid, FSGroup: &uid, FSGroupChangePolicy: &fsGroupPolicy},
				InitContainers: []corev1.Container{{
					Name:            "init-dirs",
					Image:           n.Image,
					ImagePullPolicy: corev1.PullPolicy(n.ImagePullPolicy),
					Command:         []string{"/bin/sh", "-c", "mkdir -p -m 0700 /mnt/pvc/home && mkdir -p -m 0755 /mnt/pvc/workspace"},
					VolumeMounts:    []corev1.VolumeMount{{Name: "data", MountPath: "/mnt/pvc"}},
				}},
				Containers: []corev1.Container{{
					Name:            "node",
					Image:           n.Image,
					ImagePullPolicy: corev1.PullPolicy(n.ImagePullPolicy),
					EnvFrom:         envFrom,
					VolumeMounts: []corev1.VolumeMount{
						{Name: "data", MountPath: "/home/aibworker", SubPath: "home"},
						{Name: "data", MountPath: "/workspace", SubPath: "workspace"},
					},
				}},
				Volumes: []corev1.Volume{{
					Name:         "data",
					VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName}},
				}},
			},
		},
	}

	dep, err := k.apps.Deployments(n.Namespace).Get(ctx, n.WorkloadName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		dep, err = k.apps.Deployments(n.Namespace).Create(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: n.WorkloadName, Labels: labels}, Spec: desiredSpec}, metav1.CreateOptions{})
	} else if err == nil {
		if !ownedNodeObject(dep.ObjectMeta, n) {
			return nil, remoteError("CLUSTER_OBJECT_CONFLICT", "Node Deployment belongs to another resource")
		}
		curContainer := dep.Spec.Template.Spec.Containers
		needsUpdate := dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 ||
			len(curContainer) != 1 ||
			curContainer[0].Image != n.Image ||
			curContainer[0].ImagePullPolicy != corev1.PullPolicy(n.ImagePullPolicy) ||
			dep.Spec.Template.Annotations["aib.io/config-generation"] != n.ConfigGeneration
		if needsUpdate {
			dep.Spec = desiredSpec
			dep, err = k.apps.Deployments(n.Namespace).Update(ctx, dep, metav1.UpdateOptions{})
		}
	}
	if err != nil {
		return nil, kubeError(err, true)
	}
	return json.Marshal(map[string]any{
		"deploymentName":    dep.Name,
		"uid":               dep.UID,
		"readyReplicas":     dep.Status.ReadyReplicas,
		"availableReplicas": dep.Status.AvailableReplicas,
	})
}
