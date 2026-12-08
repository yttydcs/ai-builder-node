package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAIBEventAndMessageWire(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		path  string
		query map[string]string
		body  string
	}{
		{"sources", []string{"event", "sources"}, "/event-sources", map[string]string{"scope": "project", "projectId": "project_demo"}, ""},
		{"create", []string{"event", "create-source", "--personal", "--name", "Notifications"}, "/event-sources", nil, `{"description":"","name":"Notifications","scope":"personal"}`},
		{"emit", []string{"event", "emit", "evsrc_demo", "--summary", "hello", "--payload-file", "-", "--dedup-key", "key"}, "/event-sources/evsrc_demo/emit", nil, `{"dedupKey":"key","eventType":"","payload":{"count":2},"sender":"","summary":"hello"}`},
		{"route", []string{"event", "route", "--key", "frontend", "--title", "Investigate", "--summary", "Build failed", "--details-file", "-", "--severity", "error"}, "/sessions/session_demo/messages/emit", nil, `{"details":{"count":2},"eventType":"agent.route","routeKey":"frontend","severity":"error","summary":"Build failed","title":"Investigate"}`},
		{"severity", []string{"event", "emit", "evsrc_demo", "--summary", "Warning", "--severity", "warning"}, "/event-sources/evsrc_demo/emit", nil, `{"dedupKey":"","eventType":"","sender":"","severity":"warning","summary":"Warning"}`},
		{"read", []string{"event", "read", "evt_demo"}, "/events/evt_demo", nil, ""},
		{"subscribe", []string{"event", "subscribe", "evsrc_demo", "--target-kind", "table", "--target", "tbl_demo", "--config-file", "-", "--keyword", "ok"}, "/event-sources/evsrc_demo/subscriptions", nil, `{"columnMappings":[{"columnId":"Title","jsonPath":"$.summary"}],"filter":{"keyword":"ok"},"tableMode":"append","targetId":"tbl_demo","targetKind":"table"}`},
		{"deliveries", []string{"event", "deliveries", "--source", "evsrc_demo", "--event", "evt_demo", "--subscription", "sub_demo", "--limit", "5"}, "/event-deliveries", map[string]string{"sourceId": "evsrc_demo", "eventId": "evt_demo", "subscriptionId": "sub_demo", "limit": "5"}, ""},
		{"replay", []string{"event", "replay", "dlv_demo"}, "/event-deliveries/dlv_demo/replay", nil, `{}`},
		{"channels", []string{"message", "channels", "--personal"}, "/channels", map[string]string{"scope": "personal"}, ""},
		{"send", []string{"message", "send", "ch_demo", "--text", "hello", "--title", "Subject", "--to", "recipient@example.test", "--payload-file", "-"}, "/channels/ch_demo/send", nil, `{"payload":{"count":2},"subject":"Subject","text":"hello","to":"recipient@example.test"}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1"+tc.path || r.Header.Get("Authorization") != "Bearer asrun_fixture" {
					t.Error("unexpected request", r.Method, r.URL.Path)
				}
				for key, value := range tc.query {
					if r.URL.Query().Get(key) != value {
						t.Errorf("%s=%q", key, r.URL.Query().Get(key))
					}
				}
				if len(r.URL.Query()) != len(tc.query) {
					t.Error("unexpected query", r.URL.RawQuery)
				}
				if tc.body != "" {
					var value any
					err := json.NewDecoder(r.Body).Decode(&value)
					actual, _ := json.Marshal(value)
					if r.Method != "POST" || err != nil || string(actual) != tc.body {
						t.Errorf("body = %s, err = %v", actual, err)
					}
				} else if r.Method != "GET" {
					t.Error(r.Method)
				}
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			defer server.Close()
			t.Setenv("AIB_SESSION_TOKEN", "asrun_fixture")
			t.Setenv("AIB_RUNTIME_ENDPOINT", server.URL)
			t.Setenv("AIB_PROJECT_ID", "project_demo")
			t.Setenv("AIB_SESSION_ID", "session_demo")
			input := `{"count":2}`
			if tc.name == "subscribe" {
				input = `{"tableMode":"append","columnMappings":[{"columnId":"Title","jsonPath":"$.summary"}]}`
			}
			var output bytes.Buffer
			if err := RunAIB(context.Background(), tc.args, strings.NewReader(input), &output); err != nil || !strings.Contains(output.String(), `"ok":true`) {
				t.Fatal(err, output.String())
			}
		})
	}
}

func TestAIBEventRejectsInvalidArguments(t *testing.T) {
	for _, args := range [][]string{
		{"event", "route", "--key", "frontend", "--title", "Missing summary"},
		{"event", "emit", "evsrc_demo", "--summary", "bad", "--severity", "info"},
		{"event", "emit", "../evsrc_demo", "--summary", "bad"},
		{"event", "subscribe", "evsrc_demo", "--target-kind", "script", "--target", "tbl_demo"},
		{"message", "send", "ch_demo", "--payload-file", "-"},
	} {
		if err := RunAIB(context.Background(), args, strings.NewReader("invalid JSON"), &bytes.Buffer{}); err == nil {
			t.Fatal("accepted invalid arguments", args)
		}
	}
}
