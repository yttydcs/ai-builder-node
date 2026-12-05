package platform

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/validation"
	appstyped "k8s.io/client-go/kubernetes/typed/apps/v1"
	batchtyped "k8s.io/client-go/kubernetes/typed/batch/v1"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type remoteKube struct {
	config *rest.Config
	core   *coretyped.CoreV1Client
	apps   *appstyped.AppsV1Client
	batch  *batchtyped.BatchV1Client
}

const remoteMetadataLimit = 8 << 20

// Metadata is bounded before client-go's whole-response decode. Stream clients
// are constructed separately and never use this transport.
type remoteMetadataTransport struct{ next http.RoundTripper }

func (t remoteMetadataTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	next := t.next
	if next == nil {
		next = http.DefaultTransport
	}
	response, err := next.RoundTrip(request)
	if err != nil || response.Body == nil {
		return response, err
	}
	body := response.Body
	data, readErr := io.ReadAll(io.LimitReader(body, remoteMetadataLimit+1))
	_ = body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if len(data) > remoteMetadataLimit {
		if request.Method == http.MethodPatch {
			return nil, remoteError("MUTATION_UNKNOWN", "Kubernetes write response exceeded the metadata limit; read back before retrying")
		}
		return nil, remoteError("RESULT_TOO_LARGE", "Kubernetes metadata exceeds 8 MiB; use a smaller page")
	}
	response.Body = io.NopCloser(bytes.NewReader(data))
	response.ContentLength = int64(len(data))
	return response, nil
}

func kubeRESTConfig(g RemoteGrant) (*rest.Config, error) {
	endpoint, err := url.Parse(g.Endpoint)
	if err != nil || endpoint.Scheme != "https" || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || (endpoint.Path != "" && endpoint.Path != "/") {
		return nil, remoteInvalid("Kubernetes HTTPS endpoint")
	}
	cfg := &rest.Config{Host: strings.TrimSuffix(g.Endpoint, "/"), UserAgent: "ai-builder-node/remote-v1", QPS: 20, Burst: 30, Timeout: 30 * time.Second, Proxy: func(*http.Request) (*url.URL, error) { return nil, nil }}
	if len(g.Credential.Secret) > 2<<20 {
		return nil, remoteError("INVALID_CREDENTIAL", "Kubernetes credential is too large")
	}
	switch g.Credential.Type {
	case "api_key":
		if strings.TrimSpace(g.Credential.Secret) == "" || strings.ContainsAny(g.Credential.Secret, "\x00\r\n") {
			return nil, remoteError("INVALID_CREDENTIAL", "Invalid Kubernetes API token")
		}
		cfg.BearerToken = g.Credential.Secret
	case "kubeconfig":
		raw, err := clientcmd.Load([]byte(g.Credential.Secret))
		if err != nil {
			return nil, remoteError("INVALID_CREDENTIAL", "Kubeconfig could not be parsed")
		}
		// Validate raw entries before any transport/client construction. No file loader,
		// default context, credential plugin, proxy or environment expansion is used.
		for _, cluster := range raw.Clusters {
			if cluster == nil || cluster.InsecureSkipTLSVerify || cluster.CertificateAuthority != "" || cluster.ProxyURL != "" || len(cluster.Extensions) > 0 {
				return nil, remoteError("UNSAFE_KUBECONFIG", "Kubeconfig contains unsupported TLS, proxy or external-file configuration")
			}
		}
		for _, auth := range raw.AuthInfos {
			if auth == nil || auth.Exec != nil || auth.AuthProvider != nil || auth.TokenFile != "" || auth.ClientCertificate != "" || auth.ClientKey != "" || auth.Impersonate != "" || len(auth.ImpersonateGroups) > 0 || len(auth.ImpersonateUserExtra) > 0 || auth.ImpersonateUID != "" || len(auth.Extensions) > 0 {
				return nil, remoteError("UNSAFE_KUBECONFIG", "Kubeconfig plugins, external files and impersonation are not supported")
			}
		}
		if len(raw.Extensions) > 0 || g.Context == "" {
			return nil, remoteError("INVALID_CONTEXT", "An explicit kubeconfig context is required")
		}
		selected := raw.Contexts[g.Context]
		if selected == nil {
			return nil, remoteError("INVALID_CONTEXT", "Registered kubeconfig context was not found")
		}
		cluster := raw.Clusters[selected.Cluster]
		auth := raw.AuthInfos[selected.AuthInfo]
		if cluster == nil || auth == nil {
			return nil, remoteError("INVALID_CONTEXT", "Kubeconfig context is incomplete")
		}
		if strings.TrimSuffix(cluster.Server, "/") != cfg.Host {
			return nil, remoteError("ENDPOINT_MISMATCH", "Kubeconfig server does not match the registered endpoint")
		}
		cfg.TLSClientConfig = rest.TLSClientConfig{CAData: append([]byte(nil), cluster.CertificateAuthorityData...), CertData: append([]byte(nil), auth.ClientCertificateData...), KeyData: append([]byte(nil), auth.ClientKeyData...), ServerName: cluster.TLSServerName}
		cfg.BearerToken = auth.Token
		cfg.Username = auth.Username
		cfg.Password = auth.Password
		if cfg.BearerToken == "" && cfg.Username == "" && len(cfg.CertData) == 0 {
			return nil, remoteError("INVALID_CREDENTIAL", "Kubeconfig has no supported inline authentication")
		}
	default:
		return nil, remoteError("INVALID_CREDENTIAL", "Kubernetes requires an inline kubeconfig or API token")
	}
	return cfg, nil
}
func newRemoteKube(g RemoteGrant) (*remoteKube, error) {
	cfg, err := kubeRESTConfig(g)
	if err != nil {
		return nil, err
	}
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, remoteError("INVALID_CREDENTIAL", "Kubernetes TLS credentials could not be loaded")
	}
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	httpClient.Transport = remoteMetadataTransport{next: httpClient.Transport}
	core, err := coretyped.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, remoteInvalid("Kubernetes client")
	}
	apps, err := appstyped.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, remoteInvalid("Kubernetes client")
	}
	batch, err := batchtyped.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, remoteInvalid("Kubernetes client")
	}
	return &remoteKube{config: cfg, core: core, apps: apps, batch: batch}, nil
}
func kubeError(err error, mutation bool) error {
	if err == nil {
		return nil
	}
	var upgrade *httpstream.UpgradeFailureError
	if errors.As(err, &upgrade) {
		if apierrors.IsForbidden(upgrade.Cause) || strings.Contains(upgrade.Cause.Error(), "(403 Forbidden)") {
			return remoteError("KUBERNETES_FORBIDDEN", "Kubernetes RBAC denied this operation")
		}
		if apierrors.IsUnauthorized(upgrade.Cause) || strings.Contains(upgrade.Cause.Error(), "(401 Unauthorized)") {
			return remoteError("KUBERNETES_UNAUTHORIZED", "Kubernetes rejected the credential")
		}
	}
	switch {
	case apierrors.IsForbidden(err):
		return remoteError("KUBERNETES_FORBIDDEN", "Kubernetes RBAC denied this operation")
	case apierrors.IsUnauthorized(err):
		return remoteError("KUBERNETES_UNAUTHORIZED", "Kubernetes rejected the credential")
	case apierrors.IsNotFound(err):
		return remoteError("KUBERNETES_NOT_FOUND", "Kubernetes target no longer exists")
	case apierrors.IsConflict(err) || apierrors.IsInvalid(err):
		return remoteError("KUBERNETES_CONFLICT", "Kubernetes target changed; reload it before retrying")
	case apierrors.IsResourceExpired(err):
		return remoteError("KUBERNETES_PAGE_EXPIRED", "Kubernetes page token expired; reload the list")
	}
	var failure *remoteFailure
	if errors.As(err, &failure) {
		return failure
	}
	if mutation {
		return remoteError("MUTATION_UNKNOWN", "Kubernetes write outcome is unknown; read back before retrying")
	}
	return remoteError("KUBERNETES_UNAVAILABLE", "Kubernetes request failed; verify endpoint, TLS and connectivity")
}
func runKubernetesOperation(ctx context.Context, r RemoteRequest) (json.RawMessage, error) {
	k, err := newRemoteKube(r.RemoteGrant)
	if err != nil {
		return nil, err
	}
	var result any
	if r.Kind == "action" {
		result, err = k.action(ctx, r)
	} else {
		result, err = k.query(ctx, r)
	}
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(result)
	if err != nil || len(data) > remoteResultLimit {
		return nil, remoteError("RESULT_TOO_LARGE", "Kubernetes result is too large; use a smaller page")
	}
	return data, nil
}
func validKubeName(name string) bool { return len(validation.IsDNS1123Subdomain(name)) == 0 }
func validNamespace(ns string) bool  { return ns == "" || len(validation.IsDNS1123Label(ns)) == 0 }
func objectMeta(meta metav1.ObjectMeta) RemoteObject {
	return RemoteObject{Name: meta.Name, Namespace: meta.Namespace, UID: string(meta.UID), ResourceVersion: meta.ResourceVersion}
}

type kubePage struct {
	Kind      string `json:"k"`
	Stage     int    `json:"s"`
	Token     string `json:"t,omitempty"`
	Namespace string `json:"n,omitempty"`
	Target    string `json:"w,omitempty"`
}

func parseKubePage(r RemoteRequest) (kubePage, error) {
	p := kubePage{Kind: r.Kind, Namespace: r.Namespace}
	if r.Target != nil {
		p.Target = r.Target.Kind + "/" + r.Target.Namespace + "/" + r.Target.Name + "/" + r.Target.UID
	}
	if r.ContinueToken == "" {
		return p, nil
	}
	b, e := base64.RawURLEncoding.DecodeString(r.ContinueToken)
	if e != nil || len(b) > 16384 {
		return p, remoteInvalid("page token")
	}
	var old kubePage
	if json.Unmarshal(b, &old) != nil || old.Kind != p.Kind || old.Namespace != p.Namespace || old.Target != p.Target || old.Stage < 0 || old.Stage > 4 {
		return p, remoteInvalid("page token scope")
	}
	return old, nil
}
func nextKubePage(p kubePage, token string, stage int) string {
	p.Token = token
	p.Stage = stage
	b, _ := json.Marshal(p)
	return base64.RawURLEncoding.EncodeToString(b)
}

func (k *remoteKube) query(ctx context.Context, r RemoteRequest) (RemoteQueryResult, error) {
	result := RemoteQueryResult{SampledAt: time.Now().UTC()}
	if r.Target != nil && r.Kind != "pods" {
		return result, remoteInvalid("workload filter for this query kind")
	}
	if !validNamespace(r.Namespace) {
		return result, remoteInvalid("namespace")
	}
	limit := r.Limit
	if limit == 0 {
		limit = 100
	}
	if limit < 1 || limit > 200 {
		return result, remoteInvalid("page size")
	}
	p, err := parseKubePage(r)
	if err != nil {
		return result, err
	}
	options := metav1.ListOptions{Limit: int64(limit), Continue: p.Token}
	if r.Target != nil {
		selector, err := k.workloadSelector(ctx, *r.Target)
		if err != nil {
			return result, err
		}
		if r.Namespace != "" && r.Namespace != r.Target.Namespace {
			return result, remoteInvalid("workload namespace")
		}
		r.Namespace = r.Target.Namespace
		options.LabelSelector = selector
	}
	var token string
	switch r.Kind {
	case "overview":
		if r.ContinueToken != "" {
			return result, remoteInvalid("overview cursor")
		}
		// Fetch bounded typed pages; totals are present only if every included
		// resource list is complete. Paginated samples are explicitly partial.
		pods, err := k.core.Pods(r.Namespace).List(ctx, options)
		if err != nil {
			return result, kubeError(err, false)
		}
		for _, pod := range pods.Items {
			result.Pods = append(result.Pods, describeRemotePod(pod))
		}
		result.Partial = pods.Continue != ""
		for stage := 0; stage <= 4; stage++ {
			request := r
			request.Kind = "workloads"
			request.Target = nil
			request.ContinueToken = nextKubePage(kubePage{Kind: "workloads", Namespace: r.Namespace}, "", stage)
			page, e := k.query(ctx, request)
			if e != nil {
				return result, e
			}
			result.Workloads = append(result.Workloads, page.Workloads...)
			if page.NextContinue != "" {
				cursor, _ := parseKubePage(RemoteRequest{Kind: "workloads", Namespace: r.Namespace, ContinueToken: page.NextContinue})
				if cursor.Token != "" {
					result.Partial = true
				}
			}
		}
		if !result.Partial {
			counts := &RemoteCounts{Pods: len(result.Pods), Workloads: len(result.Workloads)}
			for _, pod := range result.Pods {
				counts.TotalContainers += pod.TotalContainers
				counts.ReadyContainers += pod.ReadyContainers
				for _, c := range pod.Containers {
					if c.State == "running" {
						counts.RunningContainers++
					}
				}
			}
			result.Counts = counts
		}
	case "namespaces":
		list, err := k.core.Namespaces().List(ctx, options)
		if err != nil {
			return result, kubeError(err, false)
		}
		for _, v := range list.Items {
			result.Namespaces = append(result.Namespaces, objectMeta(v.ObjectMeta))
		}
		token = list.Continue
	case "pods":
		list, err := k.core.Pods(r.Namespace).List(ctx, options)
		if err != nil {
			return result, kubeError(err, false)
		}
		for _, v := range list.Items {
			result.Pods = append(result.Pods, describeRemotePod(v))
		}
		token = list.Continue
	case "services":
		list, err := k.core.Services(r.Namespace).List(ctx, options)
		if err != nil {
			return result, kubeError(err, false)
		}
		for _, v := range list.Items {
			entry := RemoteService{RemoteObject: objectMeta(v.ObjectMeta), Type: string(v.Spec.Type), ClusterIP: v.Spec.ClusterIP}
			for _, port := range v.Spec.Ports {
				entry.Ports = append(entry.Ports, RemoteServicePort{Name: port.Name, Port: port.Port, Protocol: string(port.Protocol), TargetPort: port.TargetPort.String()})
			}
			result.Services = append(result.Services, entry)
		}
		token = list.Continue
	case "nodes":
		list, err := k.core.Nodes().List(ctx, options)
		if err != nil {
			return result, kubeError(err, false)
		}
		for _, v := range list.Items {
			entry := RemoteNode{RemoteObject: objectMeta(v.ObjectMeta), KubeletVersion: v.Status.NodeInfo.KubeletVersion, OSImage: v.Status.NodeInfo.OSImage}
			for _, c := range v.Status.Conditions {
				if c.Type == corev1.NodeReady && c.Status != corev1.ConditionUnknown {
					ready := c.Status == corev1.ConditionTrue
					entry.Ready = &ready
				}
			}
			for label := range v.Labels {
				if strings.HasPrefix(label, "node-role.kubernetes.io/") {
					entry.Roles = append(entry.Roles, strings.TrimPrefix(label, "node-role.kubernetes.io/"))
				}
			}
			result.Nodes = append(result.Nodes, entry)
		}
		token = list.Continue
	case "workloads":
		// A stage cursor keeps a bounded, honest page across five typed API lists.
		switch p.Stage {
		case 0:
			list, e := k.apps.Deployments(r.Namespace).List(ctx, options)
			if e != nil {
				return result, kubeError(e, false)
			}
			for _, v := range list.Items {
				result.Workloads = append(result.Workloads, RemoteWorkload{RemoteObject: objectMeta(v.ObjectMeta), Kind: "Deployment", DesiredReplicas: derefReplicas(v.Spec.Replicas), ReadyReplicas: v.Status.ReadyReplicas, AvailableReplicas: v.Status.AvailableReplicas})
			}
			token = list.Continue
		case 1:
			list, e := k.apps.StatefulSets(r.Namespace).List(ctx, options)
			if e != nil {
				return result, kubeError(e, false)
			}
			for _, v := range list.Items {
				result.Workloads = append(result.Workloads, RemoteWorkload{RemoteObject: objectMeta(v.ObjectMeta), Kind: "StatefulSet", DesiredReplicas: derefReplicas(v.Spec.Replicas), ReadyReplicas: v.Status.ReadyReplicas, AvailableReplicas: v.Status.AvailableReplicas})
			}
			token = list.Continue
		case 2:
			list, e := k.apps.DaemonSets(r.Namespace).List(ctx, options)
			if e != nil {
				return result, kubeError(e, false)
			}
			for _, v := range list.Items {
				result.Workloads = append(result.Workloads, RemoteWorkload{RemoteObject: objectMeta(v.ObjectMeta), Kind: "DaemonSet", DesiredReplicas: v.Status.DesiredNumberScheduled, ReadyReplicas: v.Status.NumberReady, AvailableReplicas: v.Status.NumberAvailable})
			}
			token = list.Continue
		case 3:
			list, e := k.batch.Jobs(r.Namespace).List(ctx, options)
			if e != nil {
				return result, kubeError(e, false)
			}
			for _, v := range list.Items {
				result.Workloads = append(result.Workloads, RemoteWorkload{RemoteObject: objectMeta(v.ObjectMeta), Kind: "Job", DesiredReplicas: derefReplicas(v.Spec.Parallelism), ReadyReplicas: v.Status.Succeeded})
			}
			token = list.Continue
		case 4:
			list, e := k.batch.CronJobs(r.Namespace).List(ctx, options)
			if e != nil {
				return result, kubeError(e, false)
			}
			for _, v := range list.Items {
				result.Workloads = append(result.Workloads, RemoteWorkload{RemoteObject: objectMeta(v.ObjectMeta), Kind: "CronJob"})
			}
			token = list.Continue
		}
		if token == "" && p.Stage < 4 {
			result.NextContinue = nextKubePage(p, "", p.Stage+1)
		} else if token != "" {
			result.NextContinue = nextKubePage(p, token, p.Stage)
		}
	default:
		return result, remoteError("INVALID_QUERY", "Unsupported Kubernetes query")
	}
	if token != "" && r.Kind != "workloads" {
		result.NextContinue = nextKubePage(p, token, 0)
	}
	if result.NextContinue != "" || r.ContinueToken != "" {
		result.Partial = true
		result.Counts = nil
	}
	return result, nil
}
func derefReplicas(p *int32) int32 {
	if p == nil {
		return 1
	}
	return *p
}
func describeRemotePod(p corev1.Pod) RemotePod {
	entry := RemotePod{RemoteObject: objectMeta(p.ObjectMeta), Phase: string(p.Status.Phase), TotalContainers: len(p.Spec.Containers), Containers: []RemoteContainer{}}
	for _, owner := range p.OwnerReferences {
		entry.Owners = append(entry.Owners, RemoteOwnerReference{Kind: owner.Kind, Name: owner.Name, UID: string(owner.UID)})
	}
	for _, spec := range p.Spec.Containers {
		c := RemoteContainer{Name: spec.Name, Image: spec.Image, State: "unknown"}
		for _, status := range p.Status.ContainerStatuses {
			if status.Name == spec.Name {
				c.Ready = status.Ready
				c.RestartCount = status.RestartCount
				switch {
				case status.State.Running != nil:
					c.State = "running"
				case status.State.Waiting != nil:
					c.State = "waiting"
					c.Reason = status.State.Waiting.Reason
				case status.State.Terminated != nil:
					c.State = "terminated"
					c.Reason = status.State.Terminated.Reason
				}
			}
		}
		if c.Ready {
			entry.ReadyContainers++
		}
		entry.RestartCount += c.RestartCount
		entry.Containers = append(entry.Containers, c)
	}
	return entry
}
func validateWorkload(t RemoteWorkloadTarget, mutation bool) error {
	if !validKubeName(t.Name) || t.Namespace == "" || !validNamespace(t.Namespace) || t.UID == "" || len(t.UID) > 128 {
		return remoteInvalid("workload identity")
	}
	switch t.Kind {
	case "Deployment", "StatefulSet", "DaemonSet":
	case "Job", "CronJob":
		if mutation {
			return remoteInvalid("mutable workload kind")
		}
	default:
		return remoteInvalid("workload kind")
	}
	if mutation && t.ResourceVersion == "" {
		return remoteInvalid("workload resourceVersion")
	}
	return nil
}
func checkWorkload(meta metav1.ObjectMeta, t RemoteWorkloadTarget) error {
	if string(meta.UID) != t.UID {
		return remoteError("TARGET_REPLACED", "Kubernetes target was replaced; select it again")
	}
	if t.ResourceVersion != "" && meta.ResourceVersion != t.ResourceVersion {
		return remoteError("KUBERNETES_CONFLICT", "Kubernetes target changed; reload it before retrying")
	}
	return nil
}
func (k *remoteKube) workloadSelector(ctx context.Context, t RemoteWorkloadTarget) (string, error) {
	if err := validateWorkload(t, false); err != nil {
		return "", err
	}
	var meta metav1.ObjectMeta
	var sel *metav1.LabelSelector
	switch t.Kind {
	case "Deployment":
		v, e := k.apps.Deployments(t.Namespace).Get(ctx, t.Name, metav1.GetOptions{})
		if e != nil {
			return "", kubeError(e, false)
		}
		meta = v.ObjectMeta
		sel = v.Spec.Selector
	case "StatefulSet":
		v, e := k.apps.StatefulSets(t.Namespace).Get(ctx, t.Name, metav1.GetOptions{})
		if e != nil {
			return "", kubeError(e, false)
		}
		meta = v.ObjectMeta
		sel = v.Spec.Selector
	case "DaemonSet":
		v, e := k.apps.DaemonSets(t.Namespace).Get(ctx, t.Name, metav1.GetOptions{})
		if e != nil {
			return "", kubeError(e, false)
		}
		meta = v.ObjectMeta
		sel = v.Spec.Selector
	case "Job":
		v, e := k.batch.Jobs(t.Namespace).Get(ctx, t.Name, metav1.GetOptions{})
		if e != nil {
			return "", kubeError(e, false)
		}
		meta = v.ObjectMeta
		sel = v.Spec.Selector
	default:
		return "", remoteError("UNSUPPORTED_SELECTOR", "This workload has no direct Pod selector")
	}
	if err := checkWorkload(meta, t); err != nil {
		return "", err
	}
	if sel == nil {
		return "", remoteInvalid("workload selector")
	}
	selector, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil || selector.Empty() {
		return "", remoteInvalid("workload selector")
	}
	return labels.Selector(selector).String(), nil
}
func (k *remoteKube) action(ctx context.Context, r RemoteRequest) (RemoteActionResult, error) {
	var result RemoteActionResult
	if r.Target == nil {
		return result, remoteInvalid("action target")
	}
	target := *r.Target
	if err := validateWorkload(target, true); err != nil {
		return result, err
	}
	if r.Action != "restart" && r.Action != "scale" {
		return result, remoteInvalid("action")
	}
	if r.Action == "scale" && (target.Kind == "DaemonSet" || r.Replicas == nil || *r.Replicas < 0 || *r.Replicas > 1000 || (*r.Replicas == 0 && !r.ConfirmScaleToZero)) {
		return result, remoteInvalid("replicas or zero-scale confirmation")
	}
	var meta metav1.ObjectMeta
	var annotations map[string]string
	switch target.Kind {
	case "Deployment":
		v, e := k.apps.Deployments(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
		if e != nil {
			return result, kubeError(e, false)
		}
		meta = v.ObjectMeta
		annotations = v.Spec.Template.Annotations
	case "StatefulSet":
		v, e := k.apps.StatefulSets(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
		if e != nil {
			return result, kubeError(e, false)
		}
		meta = v.ObjectMeta
		annotations = v.Spec.Template.Annotations
	case "DaemonSet":
		v, e := k.apps.DaemonSets(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
		if e != nil {
			return result, kubeError(e, false)
		}
		meta = v.ObjectMeta
		annotations = v.Spec.Template.Annotations
	}
	if err := checkWorkload(meta, target); err != nil {
		return result, err
	}
	patch := []map[string]any{{"op": "test", "path": "/metadata/uid", "value": target.UID}, {"op": "test", "path": "/metadata/resourceVersion", "value": target.ResourceVersion}}
	if r.Action == "scale" {
		patch = append(patch, map[string]any{"op": "add", "path": "/spec/replicas", "value": *r.Replicas})
	} else {
		if _, err := time.Parse(time.RFC3339Nano, r.RestartAt); err != nil {
			return result, remoteInvalid("fixed restart timestamp")
		}
		if annotations == nil {
			patch = append(patch, map[string]any{"op": "add", "path": "/spec/template/metadata/annotations", "value": map[string]string{"kubectl.kubernetes.io/restartedAt": r.RestartAt}})
		} else {
			patch = append(patch, map[string]any{"op": "add", "path": "/spec/template/metadata/annotations/kubectl.kubernetes.io~1restartedAt", "value": r.RestartAt})
		}
	}
	data, _ := json.Marshal(patch)
	var updated metav1.ObjectMeta
	switch target.Kind {
	case "Deployment":
		v := &appsv1.Deployment{}
		e := k.apps.RESTClient().Patch(types.JSONPatchType).Namespace(target.Namespace).Resource("deployments").Name(target.Name).MaxRetries(0).Body(data).Do(ctx).Into(v)
		if e != nil {
			return result, kubeError(e, true)
		}
		updated = v.ObjectMeta
	case "StatefulSet":
		v := &appsv1.StatefulSet{}
		e := k.apps.RESTClient().Patch(types.JSONPatchType).Namespace(target.Namespace).Resource("statefulsets").Name(target.Name).MaxRetries(0).Body(data).Do(ctx).Into(v)
		if e != nil {
			return result, kubeError(e, true)
		}
		updated = v.ObjectMeta
	case "DaemonSet":
		v := &appsv1.DaemonSet{}
		e := k.apps.RESTClient().Patch(types.JSONPatchType).Namespace(target.Namespace).Resource("daemonsets").Name(target.Name).MaxRetries(0).Body(data).Do(ctx).Into(v)
		if e != nil {
			return result, kubeError(e, true)
		}
		updated = v.ObjectMeta
	}
	if string(updated.UID) != target.UID {
		return result, remoteError("MUTATION_UNKNOWN", "Kubernetes returned an unexpected object; read back the result")
	}
	target.ResourceVersion = updated.ResourceVersion
	return RemoteActionResult{Accepted: true, Target: target, Replicas: r.Replicas}, nil
}
