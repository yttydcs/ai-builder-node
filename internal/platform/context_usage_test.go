package platform

import (
	"encoding/json"
	"maps"
	"testing"
)

func TestACPContextUsage(t *testing.T) {
	cases := []struct {
		name   string
		update string
		want   map[string]any
	}{
		{"native fields", `"used":42,"size":100,"inputTokens":30,"cachedTokens":10,"outputTokens":12`,
			map[string]any{"usedTokens": int64(42), "contextWindow": int64(100), "inputTokens": int64(30), "cachedTokens": int64(10), "outputTokens": int64(12)}},
		{"snake case with zero breakdown", `"used_tokens":42,"context_window":100,"input_tokens":30,"cache_read_input_tokens":0,"output_tokens":12`,
			map[string]any{"usedTokens": int64(42), "contextWindow": int64(100), "inputTokens": int64(30), "cachedTokens": int64(0), "outputTokens": int64(12)}},
		{"total and limit aliases", `"total_tokens":42,"limit":100,"cached_tokens":12`,
			map[string]any{"usedTokens": int64(42), "totalTokens": int64(42), "contextWindow": int64(100), "cachedTokens": int64(12)}},
		{"usage only", `"usedTokens":42`, map[string]any{"usedTokens": int64(42)}},
		{"window only", `"contextWindow":100,"cachedTokens":-1,"used":2.5`,
			map[string]any{"contextWindow": int64(100)}},
		{"no occupancy or window", `"used":0,"size":0,"inputTokens":30`, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sink := newNativeSink()
			a := &ACP{emit: sink.emit, nativeID: "native"}
			a.receive(usageNotification(t, `{"method":"session/update","params":{"sessionId":"native","update":{"sessionUpdate":"usage_update",`+tc.update+`}}}`))
			assertContextUsage(t, sink.events, tc.want)
		})
	}
}

func TestCodexContextUsage(t *testing.T) {
	cases := []struct {
		name  string
		usage string
		want  map[string]any
	}{
		{"prefer last", `"tokenUsage":{"last":{"totalTokens":42,"inputTokens":30,"cachedInputTokens":10,"outputTokens":12},"total":{"totalTokens":420},"modelContextWindow":100}`,
			map[string]any{"usedTokens": int64(42), "totalTokens": int64(42), "contextWindow": int64(100), "inputTokens": int64(30), "cachedTokens": int64(10), "outputTokens": int64(12)}},
		{"fallback to total in snake case", `"token_usage":{"total":{"total_tokens":42,"input_tokens":30,"cached_input_tokens":10,"output_tokens":12},"model_context_window":100}`,
			map[string]any{"usedTokens": int64(42), "totalTokens": int64(42), "contextWindow": int64(100), "inputTokens": int64(30), "cachedTokens": int64(10), "outputTokens": int64(12)}},
		{"window only", `"tokenUsage":{"modelContextWindow":100}`, map[string]any{"contextWindow": int64(100)}},
		{"zero last stays authoritative", `"tokenUsage":{"last":{"totalTokens":0},"total":{"totalTokens":420},"modelContextWindow":null}`, nil},
		{"invalid counts", `"tokenUsage":{"last":{"totalTokens":-42},"modelContextWindow":"100"}`, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sink := newNativeSink()
			c := &Codex{emit: sink.emit, nativeID: "native"}
			c.onMessage(usageNotification(t, `{"method":"thread/tokenUsage/updated","params":{"threadId":"native",`+tc.usage+`}}`))
			assertContextUsage(t, sink.events, tc.want)
		})
	}
}

func usageNotification(t *testing.T, raw string) map[string]any {
	t.Helper()
	var message map[string]any
	if err := json.Unmarshal([]byte(raw), &message); err != nil {
		t.Fatal(err)
	}
	return message
}

func assertContextUsage(t *testing.T, events []nativeEvent, want map[string]any) {
	t.Helper()
	if want == nil {
		if len(events) != 0 {
			t.Fatalf("unexpected events: %+v", events)
		}
		return
	}
	if len(events) != 1 || events[0].kind != "context_usage" || events[0].text != "" || !maps.Equal(events[0].data, want) {
		t.Fatalf("got %+v, want one context_usage event with data %v", events, want)
	}
}
