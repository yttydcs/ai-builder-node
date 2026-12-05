package platform

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const remoteMessageLimit = 4 << 20
const remoteResultLimit = 2 << 20
const remoteInputLimit = 16 << 10
const remoteOutputChunk = 32 << 10

// A relay owns only remote connections. Its cancellation never reaches an Agent.
func (r *Runtime) remoteRelayLoop(ctx context.Context) {
	u, err := remoteRelayURL(r.cfg.ControllerURL)
	if err != nil {
		slog.Warn("remote workspace relay disabled: non-loopback controllers require TLS")
		return
	} // Legacy insecure deployments remain Agent-capable.
	id, token := r.store.Credentials()
	u.Path = "/api/v1/machines/" + url.PathEscape(id) + "/remote-relay"
	delay := time.Second
	for ctx.Err() == nil {
		dialCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		conn, resp, err := websocket.Dial(dialCtx, u.String(), &websocket.DialOptions{
			HTTPHeader: http.Header{"Authorization": {"Bearer " + token}},
			HTTPClient: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		})
		cancel()
		if err != nil && resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		if err == nil {
			delay = time.Second
			_ = serveRemoteRelay(ctx, conn, r.instance)
		} else if resp != nil && resp.StatusCode == http.StatusNotFound {
			delay = 30 * time.Second
		}
		if !wait(ctx, delay) {
			return
		}
		delay = min(30*time.Second, delay*2)
	}
}

func remoteRelayURL(origin string) (*url.URL, error) {
	u, err := url.Parse(origin)
	if err != nil || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid relay origin")
	}
	if u.Scheme == "https" {
		u.Scheme = "wss"
	} else if u.Scheme == "http" {
		ip := net.ParseIP(u.Hostname())
		if u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return nil, errors.New("remote relay requires TLS")
		}
		u.Scheme = "ws"
	} else {
		return nil, errors.New("invalid relay scheme")
	}
	return u, nil
}

func serveRemoteRelay(parent context.Context, conn *websocket.Conn, instance string) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	defer conn.CloseNow()
	conn.SetReadLimit(remoteMessageLimit)
	write := func(v RemoteEnvelope) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		if len(b) > remoteMessageLimit {
			return errors.New("relay message exceeds limit")
		}
		wc, done := context.WithTimeout(ctx, 10*time.Second)
		defer done()
		return conn.Write(wc, websocket.MessageText, b)
	}
	if err := write(RemoteEnvelope{Type: "hello", ProtocolVersion: 1, InstanceID: instance}); err != nil {
		return err
	}
	hc, done := context.WithTimeout(ctx, 15*time.Second)
	_, b, err := conn.Read(hc)
	done()
	var ack RemoteEnvelope
	if err != nil {
		return err
	}
	if json.Unmarshal(b, &ack) != nil || ack.Type != "hello_ack" || ack.ProtocolVersion != 1 {
		return errors.New("invalid relay acknowledgement")
	}
	queue := make(chan RemoteEnvelope, 64)
	manager := newRemoteManager(ctx, func(v RemoteEnvelope) error {
		select {
		case queue <- v:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
			cancel()
			return errors.New("remote relay reader is too slow")
		}
	})
	defer manager.shutdown()
	go func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case v := <-queue:
				if write(v) != nil {
					cancel()
					conn.CloseNow()
					return
				}
			case <-ticker.C:
				pc, end := context.WithTimeout(ctx, 10*time.Second)
				err := conn.Ping(pc)
				end()
				if err != nil {
					cancel()
					conn.CloseNow()
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	for {
		kind, raw, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		if kind != websocket.MessageText {
			return errors.New("relay requires JSON text frames")
		}
		var v RemoteEnvelope
		if err := json.Unmarshal(raw, &v); err != nil {
			return errors.New("invalid relay JSON")
		}
		manager.handle(v)
	}
}

type remoteFailure struct {
	code, message string
	challenge     *RemoteHostKeyChallenge
}

func (e *remoteFailure) Error() string    { return e.message }
func remoteError(code, text string) error { return &remoteFailure{code: code, message: text} }
func errorEnvelope(err error) RemoteEnvelope {
	v := RemoteEnvelope{ErrorCode: "REMOTE_FAILED", Message: "Remote connection failed"}
	var re *remoteFailure
	if errors.As(err, &re) {
		v.ErrorCode = re.code
		v.Message = re.message
		v.HostKeyChallenge = re.challenge
	}
	var exit interface{ ExitStatus() int }
	if errors.As(err, &exit) {
		v.ErrorCode = "REMOTE_EXIT"
		v.Message = fmt.Sprintf("Remote process exited with code %d", exit.ExitStatus())
	}
	return v
}

type remoteHandle struct {
	ctx      context.Context
	cancel   context.CancelFunc
	epoch    int64
	input    chan []byte
	resize   chan remoteSize
	sequence int64
}
type remoteSize struct{ cols, rows int }
type remoteManager struct {
	ctx            context.Context
	send           func(RemoteEnvelope) error
	mu             sync.Mutex
	sessions       map[string]*remoteHandle
	operations     map[string]context.CancelFunc
	seenSessions   map[string]bool
	seenOperations map[string]bool
	wg             sync.WaitGroup
	knownHosts     []string // nil selects the Node user's public known_hosts, read-only.
}

func newRemoteManager(ctx context.Context, send func(RemoteEnvelope) error) *remoteManager {
	return &remoteManager{ctx: ctx, send: send, sessions: map[string]*remoteHandle{}, operations: map[string]context.CancelFunc{}, seenSessions: map[string]bool{}, seenOperations: map[string]bool{}}
}
func (m *remoteManager) shutdown() {
	m.mu.Lock()
	for _, h := range m.sessions {
		h.cancel()
	}
	for _, c := range m.operations {
		c()
	}
	m.mu.Unlock()
	m.wg.Wait()
}
func (m *remoteManager) state(id string, h *remoteHandle, status string, err error) {
	v := RemoteEnvelope{}
	if err != nil {
		v = errorEnvelope(err)
	}
	v.Type = "session_state"
	v.SessionID = id
	v.Epoch = h.epoch
	v.Session = &RemoteSessionState{Status: status}
	_ = m.send(v)
}
func (m *remoteManager) handle(v RemoteEnvelope) {
	switch v.Type {
	case "start_session":
		m.start(v)
	case "input", "resize", "close_session":
		m.mu.Lock()
		h := m.sessions[v.SessionID]
		if h == nil || h.epoch != v.Epoch {
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()
		if v.Type == "close_session" {
			h.cancel()
			return
		}
		if v.Type == "resize" {
			if validRemoteSize(v.Cols, v.Rows) {
				select {
				case h.resize <- remoteSize{v.Cols, v.Rows}:
				default:
				}
			}
			return
		}
		b, err := base64.StdEncoding.DecodeString(v.Data)
		if err != nil || len(b) > remoteInputLimit {
			m.state(v.SessionID, h, "failed", remoteError("INVALID_INPUT", "Terminal input exceeds its limit or is invalid"))
			h.cancel()
			return
		}
		select {
		case h.input <- b:
		case <-h.ctx.Done():
		default:
			m.state(v.SessionID, h, "failed", remoteError("INPUT_BACKPRESSURE", "Terminal is not accepting input"))
			h.cancel()
		}
	case "run_operation":
		m.operation(v)
	case "cancel_operation":
		m.mu.Lock()
		if cancel := m.operations[v.OperationID]; cancel != nil {
			cancel()
		}
		m.mu.Unlock()
	}
}
func validRemoteSize(cols, rows int) bool {
	return cols >= 1 && cols <= 1000 && rows >= 1 && rows <= 1000
}
func (m *remoteManager) start(v RemoteEnvelope) {
	if !safeID.MatchString(v.SessionID) || v.Epoch < 1 || v.Open == nil {
		return
	}
	m.mu.Lock()
	if m.seenSessions[v.SessionID] {
		m.mu.Unlock()
		return
	} // Never repeat a potentially delivered open.
	ctx, cancel := context.WithCancel(m.ctx)
	h := &remoteHandle{ctx: ctx, cancel: cancel, epoch: v.Epoch, input: make(chan []byte, 16), resize: make(chan remoteSize, 8)}
	if len(m.sessions) >= 16 {
		m.mu.Unlock()
		cancel()
		m.state(v.SessionID, h, "failed", remoteError("SESSION_LIMIT", "Remote session limit reached"))
		return
	}
	if len(m.seenSessions) >= 4096 {
		m.mu.Unlock()
		m.state(v.SessionID, &remoteHandle{epoch: v.Epoch}, "failed", remoteError("LIMIT", "Remote relay history is full; reconnect the relay before opening another session"))
		return
	}
	m.seenSessions[v.SessionID] = true
	m.sessions[v.SessionID] = h
	m.wg.Add(1)
	m.mu.Unlock()
	open := *v.Open
	go func() {
		defer m.wg.Done()
		defer cancel()
		defer func() { m.mu.Lock(); delete(m.sessions, v.SessionID); m.mu.Unlock() }()
		out := &remoteOutput{m: m, id: v.SessionID, h: h}
		var err error
		switch open.Kind {
		case "ssh":
			err = m.runSSH(h, &open, out, func() { m.state(v.SessionID, h, "active", nil) })
		case "kubernetes_exec", "kubernetes_logs":
			err = m.runKubernetesStream(h, &open, out, func() { m.state(v.SessionID, h, "active", nil) })
		default:
			err = remoteError("UNSUPPORTED_KIND", "Unsupported remote session kind")
		}
		if h.ctx.Err() != nil {
			m.state(v.SessionID, h, "closed", nil)
		} else if err != nil {
			m.state(v.SessionID, h, "failed", err)
		} else {
			m.state(v.SessionID, h, "closed", nil)
		}
		code := 0
		var exit interface{ ExitStatus() int }
		if errors.As(err, &exit) {
			code = exit.ExitStatus()
		} else if err != nil {
			code = 1
		}
		_ = m.send(RemoteEnvelope{Type: "exit", SessionID: v.SessionID, Epoch: h.epoch, ExitCode: &code})
	}()
}

type remoteOutput struct {
	m  *remoteManager
	id string
	h  *remoteHandle
	mu sync.Mutex
}

func (w *remoteOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for len(p) > 0 {
		size := min(len(p), remoteOutputChunk)
		w.h.sequence++
		if err := w.m.send(RemoteEnvelope{Type: "output", SessionID: w.id, Epoch: w.h.epoch, Sequence: w.h.sequence, Data: base64.StdEncoding.EncodeToString(p[:size])}); err != nil {
			return n, err
		}
		p = p[size:]
		n += size
	}
	return n, nil
}
func (m *remoteManager) operation(v RemoteEnvelope) {
	if !safeID.MatchString(v.OperationID) || v.Request == nil {
		return
	}
	m.mu.Lock()
	if m.seenOperations[v.OperationID] {
		m.mu.Unlock()
		return
	}
	if len(m.seenOperations) >= 4096 {
		m.mu.Unlock()
		e := errorEnvelope(remoteError("LIMIT", "Remote relay history is full; reconnect the relay before running another operation"))
		e.Type = "operation_result"
		e.OperationID = v.OperationID
		_ = m.send(e)
		return
	}
	m.seenOperations[v.OperationID] = true
	if len(m.operations) >= 8 {
		m.mu.Unlock()
		e := errorEnvelope(remoteError("OPERATION_LIMIT", "Too many remote operations"))
		e.Type = "operation_result"
		e.OperationID = v.OperationID
		_ = m.send(e)
		return
	}
	ctx, cancel := context.WithTimeout(m.ctx, 60*time.Second)
	m.operations[v.OperationID] = cancel
	m.wg.Add(1)
	m.mu.Unlock()
	req := *v.Request
	go func() {
		defer m.wg.Done()
		defer cancel()
		defer func() { m.mu.Lock(); delete(m.operations, v.OperationID); m.mu.Unlock() }()
		result, err := m.runRemoteOperation(ctx, req)
		e := RemoteEnvelope{Type: "operation_result", OperationID: v.OperationID}
		if err != nil {
			e = errorEnvelope(err)
			e.Type = "operation_result"
			e.OperationID = v.OperationID
		} else {
			e.Result = result
		}
		_ = m.send(e)
	}()
}

// copyRemoteStream never retains a complete terminal/log transcript in memory.
func copyRemoteStream(dst io.Writer, src io.Reader) error {
	_, err := io.CopyBuffer(dst, src, make([]byte, remoteOutputChunk))
	return err
}

func boundedCommand(command []string) error {
	if len(command) == 0 || len(command) > 64 {
		return remoteError("INVALID_COMMAND", "Exec requires 1..64 command arguments")
	}
	total := 0
	for _, arg := range command {
		total += len(arg)
		for _, r := range arg {
			if r == 0 {
				return remoteError("INVALID_COMMAND", "Command contains NUL")
			}
		}
	}
	if total > 32768 {
		return remoteError("INVALID_COMMAND", "Command exceeds its limit")
	}
	return nil
}
func remoteInvalid(field string) error {
	return remoteError("INVALID_TARGET", fmt.Sprintf("Invalid %s", field))
}
