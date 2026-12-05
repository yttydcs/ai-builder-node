package platform

import (
	"context"
	"errors"
	"flag"
	"io"
	"net/url"
	"strings"
	"time"
)

func runAIBDevice(ctx context.Context, action string, args []string, out io.Writer) error {
	if action != "list" && action != "query" && action != "logs" && action != "exec" {
		return errors.New("unknown device subcommand; run aib device --help")
	}
	id := ""
	if action != "list" && len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		id, args = args[0], args[1:]
	}
	f := flag.NewFlagSet("aib device "+action, flag.ContinueOnError)
	f.SetOutput(out)
	format := f.String("format", "compact", "compact or json output")
	var kind, namespace, pod, container, path, method, body, operation, workload, name, uid string
	var limit, tail, replicas int
	var timeout time.Duration
	if action != "list" {
		f.StringVar(&namespace, "namespace", "", "Kubernetes namespace (defaults to device namespace)")
	}
	if action == "query" {
		f.StringVar(&kind, "kind", "", "namespaces, workloads, pods, services or nodes")
		f.IntVar(&limit, "limit", 0, "Kubernetes page size, 1..200")
		f.StringVar(&path, "path", "", "device-relative HTTP path")
	}
	if action == "logs" || action == "exec" {
		f.StringVar(&pod, "pod", "", "Kubernetes Pod name")
		f.StringVar(&container, "container", "", "Kubernetes container (defaults to first container)")
		f.StringVar(&path, "path", "", "SSH log file or device-relative HTTP path")
	}
	if action == "logs" {
		f.IntVar(&tail, "tail", 200, "last log lines, 1..2000")
	}
	if action == "exec" {
		f.StringVar(&method, "method", "", "HTTP POST, PUT, PATCH or DELETE")
		f.StringVar(&body, "body", "", "HTTP request body")
		f.StringVar(&operation, "action", "", "Kubernetes restart or scale")
		f.StringVar(&workload, "workload-kind", "", "Deployment, StatefulSet or DaemonSet")
		f.StringVar(&name, "name", "", "Kubernetes workload name")
		f.StringVar(&uid, "uid", "", "expected workload UID, if known")
		f.IntVar(&replicas, "replicas", -1, "desired replica count for scale")
		f.DurationVar(&timeout, "timeout", 30*time.Second, "operation timeout, at most 60s (HTTP at most 30s)")
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *format != "compact" && *format != "json" {
		return errors.New("format must be compact or json")
	}
	if action != "list" && !safeID.MatchString(id) {
		return errors.New("device command requires a valid device ID")
	}
	if action != "exec" && f.NArg() != 0 {
		return errors.New("unexpected device arguments; run this command with --help")
	}
	data := map[string]any{}
	put := func(key, value string) {
		if value != "" {
			data[key] = value
		}
	}
	put("kind", kind)
	put("namespace", namespace)
	put("podName", pod)
	put("container", container)
	put("path", path)
	put("method", strings.ToUpper(method))
	put("body", body)
	if action == "query" && limit != 0 {
		if limit < 1 || limit > 200 {
			return errors.New("limit must be between 1 and 200")
		}
		data["limit"] = limit
	}
	if action == "logs" {
		if tail < 1 || tail > 2000 {
			return errors.New("tail must be between 1 and 2000")
		}
		data["tailLines"] = tail
	}
	if action == "exec" {
		if timeout < time.Second || timeout > 60*time.Second || timeout%time.Second != 0 {
			return errors.New("timeout must be a whole number of seconds between 1s and 60s")
		}
		data["timeoutSeconds"] = int(timeout / time.Second)
		if operation != "" {
			if operation != "restart" && operation != "scale" || workload == "" || name == "" || f.NArg() > 0 || method != "" || pod != "" {
				return errors.New("use --action restart|scale with --workload-kind and --name")
			}
			switch strings.ToLower(workload) {
			case "deployment":
				workload = "Deployment"
			case "statefulset":
				workload = "StatefulSet"
			case "daemonset":
				workload = "DaemonSet"
			default:
				return errors.New("workload-kind must be Deployment, StatefulSet or DaemonSet")
			}
			data["action"] = operation
			data["target"] = RemoteWorkloadTarget{Kind: workload, Namespace: namespace, Name: name, UID: uid}
			if operation == "scale" {
				if replicas < 0 || replicas > 1000 {
					return errors.New("scale requires --replicas between 0 and 1000")
				}
				data["replicas"] = replicas
			}
		} else if method != "" {
			if f.NArg() > 0 || pod != "" {
				return errors.New("HTTP exec cannot include a Pod or command")
			}
		} else {
			if f.NArg() == 0 {
				return errors.New("exec requires --action, --method or -- COMMAND...")
			}
			if pod != "" {
				data["argv"] = f.Args()
			} else {
				data["command"] = strings.Join(f.Args(), " ")
			}
		}
	}
	credentials, err := loadAIBCredentials()
	if err != nil {
		return err
	}
	client, err := newAIBClient(credentials)
	if err != nil {
		return err
	}
	// An ask binding can wait five minutes for a human, then run for one minute.
	client.http.Timeout = 6*time.Minute + 15*time.Second
	method, endpoint := "GET", "/runtime/devices"
	var payload any
	if action != "list" {
		method, endpoint, payload = "POST", endpoint+"/"+url.PathEscape(id)+"/"+action, data
	}
	raw, _, err := client.request(ctx, method, endpoint, payload)
	if err != nil {
		return err
	}
	return printAIB(out, raw, *format)
}
