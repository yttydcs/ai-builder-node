package platform

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func runBoundedKubernetes(ctx context.Context, r RemoteRequest) (boundedRemoteResult, error) {
	var result boundedRemoteResult
	k, err := newRemoteKube(r.RemoteGrant)
	if err != nil {
		return result, err
	}
	if r.Pod == nil || !validNamespace(r.Pod.Namespace) || r.Pod.Namespace == "" || !validKubeName(r.Pod.PodName) {
		return result, remoteInvalid("Pod namespace/name")
	}
	target := *r.Pod
	pod, err := k.core.Pods(target.Namespace).Get(ctx, target.PodName, metav1.GetOptions{})
	if err != nil {
		return result, kubeError(err, false)
	}
	if target.PodUID != "" && target.PodUID != string(pod.UID) {
		return result, remoteError("TARGET_REPLACED", "Pod was replaced; select it again")
	}
	target.PodUID = string(pod.UID)
	if target.Container == "" && len(pod.Spec.Containers) > 0 {
		target.Container = pod.Spec.Containers[0].Name
	}
	if r.Kind == "kubernetes_logs" {
		if r.Logs == nil || r.Logs.Follow || r.Logs.TailLines == nil || *r.Logs.TailLines < 1 || *r.Logs.TailLines > 2000 {
			return result, remoteInvalid("bounded non-follow logs (tailLines 1..2000)")
		}
	} else if err := boundedCommand(r.Argv); err != nil {
		return result, err
	}
	var output boundedRemoteOutput
	manager := newRemoteManager(ctx, nil)
	h := &remoteHandle{ctx: ctx, input: make(chan []byte), resize: make(chan remoteSize)}
	open := &RemoteOpen{RemoteGrant: r.RemoteGrant, Kind: r.Kind, Target: &target, Command: r.Argv, Logs: r.Logs}
	err = manager.runKubernetesStreamMode(h, open, &output, func() {}, false)
	var exit interface{ ExitStatus() int }
	if errors.As(err, &exit) {
		result.ExitCode = exit.ExitStatus()
	} else if err != nil {
		return result, err
	}
	result.Output, result.Truncated = output.buffer.String(), output.truncated
	return result, nil
}

func runRuntimeKubernetesAction(ctx context.Context, r RemoteRequest) (json.RawMessage, error) {
	k, err := newRemoteKube(r.RemoteGrant)
	if err != nil {
		return nil, err
	}
	if r.Target == nil || !validKubeName(r.Target.Name) || r.Target.Namespace == "" || !validNamespace(r.Target.Namespace) {
		return nil, remoteInvalid("workload namespace/name")
	}
	target := *r.Target
	var meta metav1.ObjectMeta
	switch target.Kind {
	case "Deployment":
		v, e := k.apps.Deployments(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
		if e != nil {
			return nil, kubeError(e, false)
		}
		meta = v.ObjectMeta
	case "StatefulSet":
		v, e := k.apps.StatefulSets(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
		if e != nil {
			return nil, kubeError(e, false)
		}
		meta = v.ObjectMeta
	case "DaemonSet":
		v, e := k.apps.DaemonSets(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
		if e != nil {
			return nil, kubeError(e, false)
		}
		meta = v.ObjectMeta
	default:
		return nil, remoteInvalid("mutable workload kind")
	}
	if target.UID != "" && target.UID != string(meta.UID) || target.ResourceVersion != "" && target.ResourceVersion != meta.ResourceVersion {
		return nil, remoteError("TARGET_REPLACED", "Workload changed; query it again")
	}
	target.UID, target.ResourceVersion = string(meta.UID), meta.ResourceVersion
	r.Target, r.Kind = &target, "action"
	if r.Action == "restart" {
		r.RestartAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	result, err := k.action(ctx, r)
	if err != nil {
		return nil, err
	}
	return json.Marshal(result)
}
