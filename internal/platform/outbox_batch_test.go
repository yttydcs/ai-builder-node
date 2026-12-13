package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func batchStore(t *testing.T, base string) *Store {
	t.Helper()
	s, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), base)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Enroll("machine-batch", "synthetic-batch-token"); err != nil {
		t.Fatal(err)
	}
	return s
}

func queueBatchEvents(t *testing.T, s *Store, session string, events ...Event) {
	t.Helper()
	if err := s.Queue("/machines/machine-batch/sessions/"+session+"/events", map[string]any{"events": events}); err != nil {
		t.Fatal(err)
	}
}

func TestOutboxBatchPreservesFIFOAndRawNativeData(t *testing.T) {
	type request struct {
		path string
		body []byte
	}
	requests := []request{}
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		requests = append(requests, request{r.URL.Path, raw})
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer peer.Close()
	s := batchStore(t, peer.URL)
	for _, id := range []string{"old", "new"} {
		body := json.RawMessage(`{"events":[{"eventId":"` + id + `","type":"tool_call","data":{"counter":9007199254740993,"future":{"opaque":"retained"}}}]}`)
		if err := s.Queue("/machines/machine-batch/sessions/session-a/events", body); err != nil {
			t.Fatal(err)
		}
	}
	commandPath := "/machines/machine-batch/commands/command-a/result"
	if err := s.Queue(commandPath, map[string]any{"ok": true}); err != nil {
		t.Fatal(err)
	}
	queueBatchEvents(t, s, "session-a", Event{EventID: "a3", Type: "assistant_delta", Text: "three"})
	queueBatchEvents(t, s, "session-a", Event{EventID: "a4", Type: "assistant_delta", Text: "four"})
	queueBatchEvents(t, s, "session-b", Event{EventID: "b1", Type: "assistant_delta", Text: "other session"})
	client := NewClient(peer.URL, s)
	for {
		sent, err := client.FlushOne(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !sent {
			break
		}
	}
	peer.Close()
	if len(requests) != 4 || requests[1].path != "/api/v1"+commandPath || !strings.Contains(requests[3].path, "session-b") {
		t.Fatalf("FIFO/session/control boundaries changed: %d requests", len(requests))
	}
	if bytes.Count(requests[0].body, []byte("9007199254740993")) != 2 || bytes.Count(requests[0].body, []byte(`"opaque":"retained"`)) != 2 || bytes.Contains(requests[0].body, []byte("9007199254740992")) {
		t.Fatal("raw native data changed during batching")
	}
	for index, ids := range map[int][]string{0: {"old", "new"}, 2: {"a3", "a4"}, 3: {"b1"}} {
		var input struct {
			Events []Event `json:"events"`
		}
		if err := json.Unmarshal(requests[index].body, &input); err != nil || len(input.Events) != len(ids) {
			t.Fatal("invalid merged envelope", err)
		}
		for i, id := range ids {
			if input.Events[i].EventID != id {
				t.Fatal("event order or identity changed")
			}
		}
	}
}

func TestOutboxBatchBudgetsAndLegacyFallback(t *testing.T) {
	t.Run("128-events-including-existing-batch", func(t *testing.T) {
		s := batchStore(t, "https://controller.invalid")
		events := make([]Event, 127)
		for i := range events {
			events[i] = Event{EventID: fmt.Sprintf("old-%d", i), Type: "notice"}
		}
		queueBatchEvents(t, s, "session-a", events...)
		queueBatchEvents(t, s, "session-a", Event{EventID: "new-one", Type: "notice"})
		queueBatchEvents(t, s, "session-a", Event{EventID: "new-two", Type: "notice"})
		delivery, _ := s.nextDelivery()
		parts, valid := deliveryEvents(Outgoing{delivery.path, delivery.body}, "machine-batch")
		if !valid || len(parts) != 128 || len(delivery.prefix) != 2 {
			t.Fatal("event count budget ignored")
		}
	})
	t.Run("one-MiB-envelope", func(t *testing.T) {
		s := batchStore(t, "https://controller.invalid")
		events := make([]Event, 10)
		for i := range events {
			events[i] = Event{EventID: fmt.Sprintf("large-%d", i), Type: "assistant_delta", Text: strings.Repeat("x", 95000)}
		}
		queueBatchEvents(t, s, "session-a", events...)
		queueBatchEvents(t, s, "session-a", Event{EventID: "large-10", Type: "assistant_delta", Text: strings.Repeat("x", 95000)})
		queueBatchEvents(t, s, "session-a", Event{EventID: "large-11", Type: "assistant_delta", Text: strings.Repeat("x", 95000)})
		delivery, _ := s.nextDelivery()
		if len(delivery.prefix) != 2 || len(delivery.body) > 1<<20 {
			t.Fatalf("byte budget ignored: items=%d bytes=%d", len(delivery.prefix), len(delivery.body))
		}
	})
	t.Run("unknown-or-repeated-envelope-metadata-not-rewritten", func(t *testing.T) {
		for _, body := range []json.RawMessage{
			json.RawMessage(`{"events":[{"eventId":"legacy","type":"notice"}],"future":{"id":9007199254740993}}`),
			json.RawMessage(`{"events":[{"eventId":"first","type":"notice"}],"events":[{"eventId":"last","type":"notice"}]}`),
		} {
			s := batchStore(t, "https://controller.invalid")
			if err := s.Queue("/machines/machine-batch/sessions/session-a/events", body); err != nil {
				t.Fatal(err)
			}
			queueBatchEvents(t, s, "session-a", Event{EventID: "later", Type: "notice"})
			original, _ := s.First()
			delivery, _ := s.nextDelivery()
			if len(delivery.prefix) != 1 || !bytes.Equal(delivery.body, original.Body) {
				t.Fatal("legacy head was skipped or silently rewritten")
			}
		}
	})
	t.Run("oversized-single-keeps-explicit-error-and-queue", func(t *testing.T) {
		s := batchStore(t, "https://controller.invalid")
		if err := s.Queue("/test", map[string]any{"text": strings.Repeat("x", 1<<20)}); err == nil {
			t.Fatal("oversized queue entry accepted")
		}
		s.data.Outbox = []Outgoing{{Path: "/machines/machine-batch/sessions/session-a/events", Body: json.RawMessage(`{"events":[{"text":"` + strings.Repeat("x", 1<<20) + `"}]}`)}}
		if _, err := NewClient("https://controller.invalid", s).FlushOne(context.Background()); err == nil || !strings.Contains(err.Error(), "1 MiB") || len(s.data.Outbox) != 1 {
			t.Fatal("single-item limit no longer explicit or queue was consumed")
		}
	})
}

func TestOutboxBatchAcknowledgementOwnsExactPrefix(t *testing.T) {
	t.Run("append-tail-and-stale-prefix", func(t *testing.T) {
		s := batchStore(t, "https://controller.invalid")
		queueBatchEvents(t, s, "session-a", Event{EventID: "a1", Type: "notice"})
		queueBatchEvents(t, s, "session-a", Event{EventID: "a2", Type: "notice"})
		delivery, _ := s.nextDelivery()
		queueBatchEvents(t, s, "session-a", Event{EventID: "tail", Type: "notice"})
		if err := s.acknowledgeDelivery(delivery); err != nil {
			t.Fatal(err)
		}
		head, _ := s.First()
		if !bytes.Contains(head.Body, []byte("tail")) {
			t.Fatal("concurrent append tail lost")
		}
		queueBatchEvents(t, s, "session-a", Event{EventID: "enough-length", Type: "notice"})
		if err := s.acknowledgeDelivery(delivery); err == nil || len(s.data.Outbox) != 2 {
			t.Fatal("stale prefix acknowledged different entries")
		}
	})
	t.Run("failed-durable-removal-restores-prefix", func(t *testing.T) {
		s := batchStore(t, "https://controller.invalid")
		queueBatchEvents(t, s, "session-a", Event{EventID: "a1", Type: "notice"})
		queueBatchEvents(t, s, "session-a", Event{EventID: "a2", Type: "notice"})
		delivery, _ := s.nextDelivery()
		originalPath := s.path
		s.path = t.TempDir()
		if err := s.acknowledgeDelivery(delivery); err == nil {
			t.Fatal("expected atomic replacement failure")
		}
		s.path = originalPath
		after, _ := s.nextDelivery()
		if !reflect.DeepEqual(delivery.prefix, after.prefix) {
			t.Fatal("failed commit consumed durable prefix")
		}
	})
	t.Run("inspection-pruning-only-commits-with-removal", func(t *testing.T) {
		s := batchStore(t, "https://controller.invalid")
		for i := 0; i < 257; i++ {
			s.data.Commands[fmt.Sprintf("inspection-%03d", i)] = CommandRecord{Fingerprint: strings.Repeat("a", 64), Complete: true, Result: map[string]any{"ok": true}, InspectionAt: int64(i + 1)}
		}
		if err := s.Queue("/machines/machine-batch/commands/inspection-000/result", map[string]any{"ok": true}); err != nil {
			t.Fatal(err)
		}
		delivery, _ := s.nextDelivery()
		originalPath := s.path
		s.path = t.TempDir()
		if err := s.acknowledgeDelivery(delivery); err == nil {
			t.Fatal("expected atomic replacement failure")
		}
		s.path = originalPath
		if len(s.data.Commands) != 257 || len(s.data.Outbox) != 1 {
			t.Fatal("failed save committed inspection pruning")
		}
		if err := s.acknowledgeDelivery(delivery); err != nil || len(s.data.Commands) != 256 || len(s.data.Outbox) != 0 {
			t.Fatal("single-result inspection pruning changed", err)
		}
	})
}

func TestOutboxBatchLostReceiptRestartAndReplay(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]Event{}
	order := []string{}
	calls := 0
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Events []Event `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		calls++
		for _, event := range input.Events {
			if old, exists := seen[event.EventID]; exists {
				if old.Text != event.Text {
					t.Error("replay content changed")
				}
			} else {
				seen[event.EventID] = event
				order = append(order, event.EventID)
			}
		}
		drop := calls == 1
		mu.Unlock()
		if drop {
			connection, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			_ = connection.Close()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer peer.Close()
	s := batchStore(t, peer.URL)
	queueBatchEvents(t, s, "session-a", Event{EventID: "old-one", Type: "assistant_delta", Text: "one"}, Event{EventID: "old-two", Type: "assistant_delta", Text: "two"})
	queueBatchEvents(t, s, "session-a", Event{EventID: "new-one", Type: "assistant_delta", Text: "three"})
	if _, err := NewClient(peer.URL, s).FlushOne(context.Background()); err == nil {
		t.Fatal("lost ACK incorrectly succeeded")
	}
	if len(s.data.Outbox) != 2 {
		t.Fatal("uncertain transport consumed durable entries")
	}
	statePath := s.path
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(statePath, peer.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if len(reopened.data.Outbox) != 2 {
		t.Fatal("uncertain batch lost during restart")
	}
	if _, err := NewClient(peer.URL, reopened).FlushOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	peer.Close()
	if len(reopened.data.Outbox) != 0 || calls != 2 || len(seen) != 3 || !reflect.DeepEqual(order, []string{"old-one", "old-two", "new-one"}) {
		t.Fatal("replay duplicated, reordered or lost events")
	}
}

func batchRejection(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code, "message": "synthetic atomic rejection"}})
}

func TestOutboxBatchKnownAtomicRejectionAdvancesOnlyValidHead(t *testing.T) {
	for _, rejection := range []struct {
		status int
		code   string
	}{{400, "INVALID_ARGUMENT"}, {409, "EVENT_CONFLICT"}, {409, "STATE_CONFLICT"}} {
		t.Run(rejection.code, func(t *testing.T) {
			var s *Store
			requests := [][]string{}
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var input struct {
					Events []Event `json:"events"`
				}
				if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
					t.Error(err)
					return
				}
				ids := []string{}
				for _, event := range input.Events {
					ids = append(ids, event.EventID)
				}
				requests = append(requests, ids)
				if len(ids) > 1 || ids[0] == "bad" {
					batchRejection(w, rejection.status, rejection.code)
					return
				}
				queueBatchEvents(t, s, "session-a", Event{EventID: "tail", Type: "notice"})
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"ok":true}`)
			}))
			defer peer.Close()
			s = batchStore(t, peer.URL)
			queueBatchEvents(t, s, "session-a", Event{EventID: "valid", Type: "notice"})
			queueBatchEvents(t, s, "session-a", Event{EventID: "bad", Type: "notice"})
			client := NewClient(peer.URL, s)
			if sent, err := client.FlushOne(context.Background()); err != nil || !sent {
				t.Fatal("valid original head did not advance", err)
			}
			if len(s.data.Outbox) != 2 || !bytes.Contains(s.data.Outbox[0].Body, []byte("bad")) || !bytes.Contains(s.data.Outbox[1].Body, []byte("tail")) {
				t.Fatal("fallback ACK lost bad head or concurrent tail")
			}
			if _, err := client.FlushOne(context.Background()); err == nil || len(s.data.Outbox) != 2 {
				t.Fatal("rejected original head was consumed or error hidden")
			}
			peer.Close()
			if !reflect.DeepEqual(requests, [][]string{{"valid", "bad"}, {"valid"}, {"bad", "tail"}, {"bad"}}) {
				t.Fatal("fallback did not send exactly one original head", requests)
			}
		})
	}
}

func TestOutboxBatchUncertainOrUnauthorizedOutcomeNeverSplits(t *testing.T) {
	for _, rejection := range []struct {
		status int
		code   string
	}{{400, "UNKNOWN_VALIDATION"}, {409, "UNKNOWN_CONFLICT"}, {500, "INTERNAL_ERROR"}, {401, "UNAUTHORIZED"}, {403, "FORBIDDEN"}, {404, "NOT_FOUND"}} {
		t.Run(rejection.code, func(t *testing.T) {
			requests := 0
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				batchRejection(w, rejection.status, rejection.code)
			}))
			defer peer.Close()
			s := batchStore(t, peer.URL)
			queueBatchEvents(t, s, "session-a", Event{EventID: "one", Type: "notice"})
			queueBatchEvents(t, s, "session-a", Event{EventID: "two", Type: "notice"})
			if _, err := NewClient(peer.URL, s).FlushOne(context.Background()); err == nil || len(s.data.Outbox) != 2 {
				t.Fatal("rejected/unknown outcome changed durable queue")
			}
			peer.Close()
			if requests != 1 {
				t.Fatal("unknown outcome triggered a split retry")
			}
		})
	}
	t.Run("in-flight-deadline", func(t *testing.T) {
		started := make(chan struct{}, 1)
		requests := 0
		peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			requests++
			started <- struct{}{}
			<-r.Context().Done()
		}))
		defer peer.Close()
		s := batchStore(t, peer.URL)
		queueBatchEvents(t, s, "session-a", Event{EventID: "one", Type: "notice"})
		queueBatchEvents(t, s, "session-a", Event{EventID: "two", Type: "notice"})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := NewClient(peer.URL, s).FlushOne(ctx); done <- err }()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("request did not reach local peer")
		}
		if err := <-done; err == nil || len(s.data.Outbox) != 2 {
			t.Fatal("timed-out outcome consumed durable queue")
		}
		peer.Close()
		if requests != 1 {
			t.Fatal("timed-out outcome split the request")
		}
	})
}

func TestFullOutboxRestartSettlesOnce(t *testing.T) {
	const base = "https://controller.invalid"
	s := batchStore(t, base)
	item := Outgoing{"/machines/machine-batch/sessions/old/events", json.RawMessage("{\"events\":[{\"type\":\"status\"}]}")}
	for range 10000 {
		s.data.Outbox = append(s.data.Outbox, item)
	}
	if _, err := s.Begin(Command{ID: "pending"}, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if err := s.SetActive("active", true); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		var err error
		s, err = OpenStore(s.path, base)
		if err != nil {
			t.Fatal(err)
		}
		if len(s.data.Outbox) != 10002 || !bytes.Contains(s.data.Outbox[10000].Body, []byte("restarted")) || !bytes.Contains(s.data.Outbox[10001].Body, []byte("interrupted")) {
			t.Fatal("incorrect recovery queue")
		}
	}
	defer s.Close()
	if !s.outboxFull() || s.Queue(item.Path, item.Body) == nil {
		t.Fatal("normal enqueue used recovery capacity")
	}
	delivery, ok := s.nextDelivery()
	if !ok || s.acknowledgeDelivery(delivery) != nil || s.outboxFull() {
		t.Fatal("could not drain recovered queue")
	}
	if err := s.Queue(item.Path, item.Body); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceInspectionHistory(t *testing.T) {
	s := batchStore(t, "https://controller.invalid")
	for _, kind := range []string{"workspace_diff", "workspace_probe", "workspace_delete"} {
		c := Command{ID: kind, Type: kind, MachineID: "machine-batch"}
		if _, err := s.Begin(c, strings.Repeat("a", 64)); err != nil {
			t.Fatal(err)
		}
		if err := s.Complete(c, map[string]any{"ok": true}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 256 {
		s.data.Commands[fmt.Sprint(i)] = CommandRecord{InspectionAt: time.Now().UnixNano(), Complete: true}
	}
	for _, kind := range []string{"workspace_diff", "workspace_probe", "workspace_delete"} {
		if _, ok := s.data.Commands[kind]; !ok {
			t.Fatal("pruned pending result", kind)
		}
		if err := s.Acknowledge(); err != nil {
			t.Fatal(err)
		}
		if _, ok := s.data.Commands[kind]; ok != (kind == "workspace_delete") {
			t.Fatal("unexpected retention", kind)
		}
	}
}
