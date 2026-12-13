package platform

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func emitTestEvent(t *testing.T, kind string, data map[string]any) Event {
	t.Helper()
	r := &Runtime{store: batchStore(t, "https://controller.invalid")}
	if err := r.emit("session-test", kind, "event text", data); err != nil {
		t.Fatal(err)
	}
	outgoing, ok := r.store.First()
	if !ok {
		t.Fatal("event was not queued")
	}
	var body struct{ Events []Event }
	if err := json.Unmarshal(outgoing.Body, &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Events) != 1 {
		t.Fatalf("queued %d events, want 1", len(body.Events))
	}
	event := body.Events[0]
	if event.Type != kind || event.Text != "event text" {
		t.Fatal("event type or text changed")
	}
	return event
}

func TestEmitTruncatedEventPreservesMetadata(t *testing.T) {
	metadata := map[string]any{
		"toolCallId": "call-1", "id": "event-1", "parentToolCallId": "parent-1",
		"turnId": "turn-1", "turn_id": "turn-1", "type": "tool_execution_end",
		"toolName": "mcp__ai_builder_memory__memory_read", "name": "memory_read",
		"tool": "memory_read", "title": "Read memory", "status": "error",
		"sessionUpdate": "tool_call_update", "isError": true,
		"exitCode": float64(1), "durationMs": float64(123.5),
	}
	for _, kind := range []string{"tool_call", "tool_result", "notice"} {
		t.Run(kind, func(t *testing.T) {
			data := map[string]any{"output": strings.Repeat("记忆正文", 10000)}
			for key, value := range metadata {
				data[key] = value
			}
			event := emitTestEvent(t, kind, data)
			if event.Data["truncated"] != true {
				t.Fatal("large event was not truncated")
			}
			for key, want := range metadata {
				if got := event.Data[key]; got != want {
					t.Errorf("%s = %v, want %v", key, got, want)
				}
			}
			details, ok := event.Data["details"].(string)
			raw, err := json.Marshal(data)
			if err != nil {
				t.Fatal(err)
			}
			if !ok || len(details) == 0 || len(details) > 60000 || !utf8.ValidString(details) || !bytes.HasPrefix(raw, []byte(details)) {
				t.Fatal("details must contain a bounded valid UTF-8 prefix")
			}
			if len(event.Data) != len(metadata)+2 || data["output"] == nil || data["truncated"] != nil {
				t.Fatal("unexpected retained fields or input data mutation")
			}
		})
	}
}

func TestEmitTruncatedEventNestedIsError(t *testing.T) {
	for _, tc := range []struct {
		name   string
		data   map[string]any
		want   any
		exists bool
	}{
		{"nested error", map[string]any{"result": map[string]any{"isError": true}}, true, true},
		{"explicit false", map[string]any{"isError": false, "result": map[string]any{"isError": true}}, false, true},
		{"nested false", map[string]any{"result": map[string]any{"isError": false}}, nil, false},
		{"nested non-bool", map[string]any{"result": map[string]any{"isError": "true"}}, nil, false},
		{"non-map result", map[string]any{"result": "error"}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.data["output"] = strings.Repeat("x", 100001)
			event := emitTestEvent(t, "tool_result", tc.data)
			if got, exists := event.Data["isError"]; exists != tc.exists || got != tc.want {
				t.Fatalf("isError = %v (exists %v), want %v (exists %v)", got, exists, tc.want, tc.exists)
			}
		})
	}
}

func TestEmitTruncatedEventBoundsSerializedSize(t *testing.T) {
	for _, text := range []string{"x", "\"\\", "\x00", "<>&", "记忆"} {
		t.Run(text, func(t *testing.T) {
			data := map[string]any{
				"content":    strings.Repeat(text, 100001),
				"toolCallId": "call-1",
				"title":      strings.Repeat(text, 100001),
				"name":       strings.Repeat("\x00", 512),
				"tool":       map[string]any{"nested": "ignored"},
				"status":     []string{"ignored"},
				"durationMs": json.Number("1" + strings.Repeat("0", 100001)),
			}
			for _, key := range []string{"id", "parentToolCallId", "turnId", "turn_id", "type", "toolName", "sessionUpdate", "isError", "exitCode"} {
				data[key] = strings.Repeat("x", 510)
			}
			event := emitTestEvent(t, "tool_result", data)
			raw, err := json.Marshal(event.Data)
			if err != nil {
				t.Fatal(err)
			}
			if len(raw) >= 70000 {
				t.Fatalf("truncated data is too large: %d bytes", len(raw))
			}
			if event.Data["truncated"] != true || event.Data["toolCallId"] != "call-1" {
				t.Fatal("truncation marker or correlation lost")
			}
			for _, key := range []string{"title", "name", "tool", "status", "durationMs"} {
				if _, exists := event.Data[key]; exists {
					t.Errorf("oversized or non-scalar %s was retained", key)
				}
			}
			details := event.Data["details"].(string)
			if len(details) > 60000 || !utf8.ValidString(details) {
				t.Fatal("details exceeded byte budget or contain invalid UTF-8")
			}
		})
	}
}

func TestTruncateEventDataEscapedPrefix(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"quotes", strings.Repeat("\"", 60000)},
		{"backslashes", strings.Repeat("\\", 60000)},
		{"control characters", strings.Repeat("\x00", 60000)},
		{"mixed UTF-8", strings.Repeat("\x00记忆", 10000)},
		{"empty", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := truncateEventData(nil, []byte(tc.raw))
			details := data["details"].(string)
			if !utf8.ValidString(details) || !strings.HasPrefix(tc.raw, details) {
				t.Fatal("details must be a valid UTF-8 prefix")
			}
			if (tc.name == "quotes" || tc.name == "backslashes") && len(details) <= 10000 {
				t.Fatalf("readable prefix was over-truncated: %d bytes", len(details))
			}
			encoded, err := json.Marshal(details)
			if err != nil {
				t.Fatal(err)
			}
			if len(details) > 60000 || len(encoded) > 60002 {
				t.Fatalf("details exceeded budget: raw=%d encoded=%d", len(details), len(encoded))
			}
			raw, err := json.Marshal(data)
			if err != nil {
				t.Fatal(err)
			}
			if len(raw) >= 70000 {
				t.Fatalf("truncated data is too large: %d bytes", len(raw))
			}
		})
	}
}

func TestEmitUntruncatedEventDataUnchanged(t *testing.T) {
	for _, kind := range []string{"tool_call", "tool_result", "notice"} {
		t.Run(kind, func(t *testing.T) {
			for _, size := range []int{0, 99999, 100000} {
				data := map[string]any{
					"toolCallId": "call-1", "output": "",
					"result":  map[string]any{"isError": true},
					"unknown": []any{"preserved", true},
				}
				if size > 0 {
					raw, err := json.Marshal(data)
					if err != nil {
						t.Fatal(err)
					}
					data["output"] = strings.Repeat("x", size-len(raw))
				}
				event := emitTestEvent(t, kind, data)
				if !reflect.DeepEqual(event.Data, data) {
					t.Fatalf("data changed at size %d", size)
				}
			}
		})
	}
}

func TestEmitSanitizesTextBeforeSplitting(t *testing.T) {
	r := &Runtime{store: batchStore(t, "https://controller.invalid")}
	prefix := strings.Repeat("a", 99996)
	if err := r.emit("session-test", "assistant_delta", prefix+"\x00\xff\n\tz", nil); err != nil {
		t.Fatal(err)
	}
	var body struct{ Events []Event }
	if len(r.store.data.Outbox) != 1 || json.Unmarshal(r.store.data.Outbox[0].Body, &body) != nil || len(body.Events) != 1 || body.Events[0].Text != prefix+"\uFFFD\n\tz" {
		t.Fatal("text was split or sanitized incorrectly")
	}
}

func TestPermissionRequestDetailBudget(t *testing.T) {
	large := strings.Repeat("\"\\界", 250000)
	options := []any{map[string]any{"id": "allow", "name": "Allow"}}
	data := map[string]any{"requestId": "req", "title": strings.Repeat("x", 2000), "options": options, "details": large, "toolCall": large, "params": large}
	event := emitTestEvent(t, "permission_request", data)
	raw, err := json.Marshal(event)
	if err != nil || len(raw) > 256<<10 || event.Data["truncated"] != true {
		t.Fatal(len(raw), err)
	}
	for _, key := range []string{"requestId", "title", "options"} {
		if !reflect.DeepEqual(event.Data[key], data[key]) {
			t.Fatal("changed permission field", key)
		}
	}
	for _, key := range []string{"details", "toolCall", "params"} {
		if stringValue(event.Data, key) == "" || data[key] != large {
			t.Fatal("missing preview or modified original", key)
		}
	}
}
