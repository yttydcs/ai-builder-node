package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestM4AIBDeviceCommandsAndHelp(t *testing.T) {
	m3Home(t)
	t.Setenv("AIB_SESSION_TOKEN", "asess_"+strings.Repeat("d", 32))
	var method, path string
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.Path
		body = nil
		if r.Header.Get("Authorization") != "Bearer asess_"+strings.Repeat("d", 32) {
			t.Error("missing session identity")
		}
		if r.Method == "POST" {
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
		}
		io.WriteString(w, `{"ok":true}`)
	}))
	defer server.Close()
	t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
	for _, tc := range []struct {
		args   []string
		action string
		want   map[string]any
	}{
		{[]string{"list"}, "", nil},
		{[]string{"query", "device_x", "--kind", "pods", "--namespace", "app", "--limit", "10", "--format", "json"}, "query", map[string]any{"kind": "pods", "namespace": "app", "limit": float64(10)}},
		{[]string{"query", "device_x", "--path", "/health"}, "query", map[string]any{"path": "/health"}},
		{[]string{"logs", "device_x", "--namespace", "app", "--pod", "web", "--container", "main", "--tail", "20"}, "logs", map[string]any{"podName": "web", "tailLines": float64(20)}},
		{[]string{"logs", "device_x", "--path", "/var/log/app.log"}, "logs", map[string]any{"path": "/var/log/app.log", "tailLines": float64(200)}},
		{[]string{"exec", "device_x", "--timeout", "60s", "--", "echo", "hello"}, "exec", map[string]any{"command": "echo hello", "timeoutSeconds": float64(60)}},
		{[]string{"exec", "device_x", "--namespace", "app", "--pod", "web", "--", "id"}, "exec", map[string]any{"podName": "web"}},
		{[]string{"exec", "device_x", "--method", "POST", "--path", "/jobs", "--body", "{}"}, "exec", map[string]any{"method": "POST", "body": "{}"}},
		{[]string{"exec", "device_x", "--namespace", "app", "--action", "scale", "--workload-kind", "deployment", "--name", "web", "--uid", "uid-web", "--replicas", "0"}, "exec", map[string]any{"action": "scale", "replicas": float64(0)}},
	} {
		var out bytes.Buffer
		if err := RunAIB(context.Background(), append([]string{"device"}, tc.args...), nil, &out); err != nil {
			t.Fatal(tc.args, err)
		}
		wantPath := "/api/v1/runtime/devices"
		wantMethod := "GET"
		if tc.action != "" {
			wantPath += "/device_x/" + tc.action
			wantMethod = "POST"
		}
		if path != wantPath || method != wantMethod {
			t.Fatal(tc.args, path, method)
		}
		for key, want := range tc.want {
			if body[key] != want {
				t.Fatal(tc.args, key, body[key])
			}
		}
	}
	t.Setenv("AIB_SESSION_TOKEN", "")
	for _, args := range [][]string{{"device", "--help"}, {"device", "list", "--help"}, {"device", "query", "--help"}, {"device", "logs", "--help"}, {"device", "exec", "--help"}} {
		var out bytes.Buffer
		if err := RunAIB(context.Background(), args, nil, &out); err != nil || out.Len() == 0 {
			t.Fatal(args, err)
		}
	}
	for _, args := range [][]string{{"query"}, {"list", "extra"}, {"logs", "device_x", "--tail", "2001"}, {"exec", "device_x", "--timeout", "61s", "--", "id"}, {"exec", "device_x", "--action", "scale", "--name", "web", "--workload-kind", "Deployment"}, {"list", "--format", "xml"}} {
		if err := RunAIB(context.Background(), append([]string{"device"}, args...), nil, io.Discard); err == nil {
			t.Fatal("accepted invalid device command", args)
		}
	}
}
