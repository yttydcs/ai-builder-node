package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCodexSteerTurnEndsDuringRPC(t *testing.T) {
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	disconnected := make(chan struct{})
	wire := &Wire{in: writer, done: disconnected, pending: map[string]chan wireResponse{}}
	c := &Codex{wire: wire, nativeID: "thread", turnID: "turn", turnDone: make(chan error, 1)}
	result := make(chan error, 1)
	go func() { result <- c.Steer(t.Context(), PromptInput{Text: "follow"}) }()
	if _, err := reader.Read(make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	c.turnDone = nil
	c.mu.Unlock()
	close(disconnected)
	if err := <-result; !errors.Is(err, errNoActiveNativeTurn) {
		t.Fatal(err)
	}
}

type steeringAdapter struct {
	reclaimAdapter
	active chan error
	calls  []string
}

func (a *steeringAdapter) StartInput(_ context.Context, input PromptInput) (<-chan error, error) {
	a.calls = append(a.calls, "start "+input.Text)
	done := make(chan error)
	if input.Text == "hold" {
		a.active = done
	} else {
		close(done)
	}
	return done, nil
}

func (a *steeringAdapter) Steer(_ context.Context, input PromptInput) error {
	a.calls = append(a.calls, "steer "+input.Text)
	if input.Text == "race" {
		close(a.active)
		return errNoActiveNativeTurn
	}
	return nil
}

func TestRuntimeSteer(t *testing.T) {
	r, cmd := reclaimRuntime(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r.ctx = ctx
	s := addReclaimSession(t, r, cmd.SessionID, time.Now())
	a := &steeringAdapter{}
	s.adapter = a
	send := func(kind, text string) {
		t.Helper()
		if err := r.dispatch(Command{ID: text, MachineID: "machine-test", SessionID: cmd.SessionID, Type: kind, Payload: map[string]any{"text": text}}); err != nil {
			t.Fatal(err)
		}
	}
	send("message", "hold")
	send("steer", "follow")
	send("steer", "race")
	r.wg.Wait()
	send("steer", "idle")
	r.wg.Wait()
	if got := strings.Join(a.calls, ", "); got != "start hold, steer follow, steer race, start race, start idle" {
		t.Fatal(got)
	}
	for _, id := range []string{"hold", "follow", "race", "idle"} {
		if result := r.store.data.Commands[id].Result; !boolValue(result, "ok") {
			t.Fatal(id, result)
		}
	}
}

type stalledCodexInput struct {
	approvalOutput
	done chan struct{}
}

func (in *stalledCodexInput) Close() error {
	close(in.done)
	return nil
}

func TestInterruptTimeoutDrainsCloseAndRetiresWorker(t *testing.T) {
	t.Parallel()
	r, cmd := reclaimRuntime(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r.ctx = ctx
	s := addReclaimSession(t, r, cmd.SessionID, time.Now())
	in := &stalledCodexInput{done: make(chan struct{})}
	wire := &Wire{in: in, done: in.done, pending: map[string]chan wireResponse{}}
	s.adapter = &Codex{wire: wire, turnID: "turn", turnDone: make(chan error, 1)}
	s.caps.Interrupt = true
	for _, kind := range []string{"interrupt", "close"} {
		if err := r.dispatch(Command{ID: kind, MachineID: "machine-test", SessionID: cmd.SessionID, Type: kind}); err != nil {
			t.Fatal(err)
		}
	}
	r.wg.Wait()
	result := r.store.data.Commands["interrupt"].Result
	if ctx.Err() != nil || !strings.Contains(stringValue(result, "error"), "turn/interrupt timed out") {
		t.Fatal(result)
	}
	if !strings.Contains(in.String(), "turn/interrupt") || !boolValue(r.store.data.Commands["close"].Result, "ok") || len(r.queues) != 0 {
		t.Fatal("interrupt did not drain through close and retire the queue")
	}
	select {
	case <-in.done:
	default:
		t.Fatal("Codex input still open")
	}
}

func TestSessionQueueConcurrentDispatchAndReuse(t *testing.T) {
	r, cmd := reclaimRuntime(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r.ctx = ctx
	for batch := range 2 {
		var sends sync.WaitGroup
		for i := range 12 {
			sends.Go(func() {
				c := Command{ID: fmt.Sprintf("cmd-%d-%d", batch, i), MachineID: "machine-test", SessionID: cmd.SessionID, Type: "message"}
				if err := r.dispatch(c); err != nil {
					t.Error(err)
				}
			})
		}
		sends.Wait()
		r.wg.Wait()
		if len(r.queues) != 0 || len(r.sessionPending) != 0 {
			t.Fatal("idle session queue retained")
		}
		for id, record := range r.store.data.Commands {
			if !record.Complete {
				t.Fatal("lost command", id)
			}
		}
	}
}

func TestACPPermissionPublishedBeforeEventAndRetryable(t *testing.T) {
	reader, writer := io.Pipe()
	_ = reader.Close()
	a := &ACP{wire: &Wire{in: writer}, permissions: map[string]acpPermission{}}
	var id, option string
	a.emit = func(kind, _ string, data map[string]any) error {
		if kind == "permission_request" {
			id = stringValue(data, "requestId")
			option = stringValue(arrayValue(data, "options")[0].(map[string]any), "id")
			if !a.HasPendingPermissions() {
				t.Fatal("request published before registration")
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if err := a.Permission(ctx, id, option); !errors.Is(err, context.Canceled) {
				t.Fatalf("reply did not wait for publication: %v", err)
			}
		}
		return nil
	}
	a.receive(map[string]any{"id": "req", "method": "session/request_permission", "params": map[string]any{"options": []any{map[string]any{"optionId": "allow", "kind": "allow_once"}}}})
	if err := a.Permission(t.Context(), id, option); !errors.Is(err, io.ErrClosedPipe) || !a.HasPendingPermissions() {
		t.Fatalf("failed reply lost request: %v", err)
	}
	out := &approvalOutput{}
	a.wire.in = out
	if err := a.Permission(t.Context(), id, option); err != nil || a.HasPendingPermissions() || !strings.Contains(out.String(), `"optionId":"allow"`) {
		t.Fatalf("retry failed: %v, %s", err, out)
	}
}
