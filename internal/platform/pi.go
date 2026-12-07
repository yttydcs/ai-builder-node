package platform

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"
)

type piResponse struct {
	data map[string]any
	err  error
}

type piPending struct {
	command string
	ch      chan piResponse
}

// Pi is controlled through its documented JSONL RPC mode, not a model API.
type Pi struct {
	historicalModel string
	modelFallbackState
	defaultConfig NativeConfigResult
	modelDefaults map[string]map[string]string
	defaultSchema []NativeConfigOption
	profile       HarnessConfig
	cwd           string
	emit          Emit
	mu            sync.Mutex
	wire          *Wire
	next          uint64
	pending       map[string]piPending
	turnDone      chan error
	runErr        error
	closed        bool
	failure       error
	options       SessionOptions
}

func NewPi(profile HarnessConfig, cwd string, emit Emit) (Adapter, error) {
	if emit == nil {
		return nil, errors.New("Pi event sink is required")
	}
	return &Pi{profile: profile, cwd: cwd, emit: emit, pending: map[string]piPending{}}, nil
}

func (p *Pi) Open(ctx context.Context, resumeID string) (string, Capabilities, error) {
	startupTimeout, err := p.profile.startupTimeout()
	if err != nil {
		return "", Capabilities{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	p.mu.Lock()
	if p.wire != nil || p.closed {
		p.mu.Unlock()
		return "", Capabilities{}, errors.New("Pi adapter already opened or closed")
	}
	p.mu.Unlock()
	w, err := StartWire(p.profile, p.cwd, p.onMessage, p.onExit)
	if err != nil {
		return "", Capabilities{}, err
	}
	p.mu.Lock()
	p.wire = w
	p.mu.Unlock()
	fail := func(err error) (string, Capabilities, error) { return "", Capabilities{}, errors.Join(err, p.Close()) }
	if resumeID != "" {
		if initial, readErr := p.call(ctx, "get_state", nil); readErr == nil {
			p.rememberPiDefault(initial)
		}
		if !filepath.IsAbs(resumeID) {
			return fail(errors.New("Pi native resume requires an absolute sessionFile path, not a session UUID"))
		}
		result, err := p.call(ctx, "switch_session", map[string]any{"sessionPath": resumeID})
		if err != nil {
			return fail(err)
		}
		if boolValue(result, "cancelled") {
			return fail(errors.New("Pi extension cancelled loading the native session"))
		}
	} else {
		result, err := p.call(ctx, "new_session", nil)
		if err != nil {
			return fail(err)
		}
		if boolValue(result, "cancelled") {
			return fail(errors.New("Pi extension cancelled creating a native session"))
		}
	}
	state, err := p.call(ctx, "get_state", nil)
	if err != nil {
		return fail(err)
	}
	if boolValue(state, "isStreaming") || boolValue(state, "isCompacting") {
		return fail(errors.New("Pi native session is busy after opening"))
	}
	if resumeID == "" {
		p.rememberPiDefault(state)
	} else {
		model := objectValue(state, "model")
		if provider, id := stringValue(model, "provider"), stringValue(model, "id"); provider != "" && id != "" {
			p.historicalModel = provider + "/" + id
		}
	}
	if resumeID == "" && p.options.ModelID != "" && p.defaultConfig.ModelID != "" && p.options.ModelID != p.defaultConfig.ModelID {
		if options, observed, err := p.nativeConfig(ctx); err == nil && observed == p.defaultConfig.ModelID {
			p.defaultSchema = catalogOptionDefaults(options, p.defaultConfig.ConfigOptions)
		}
	}
	if err := p.configureWithFallback(ctx, p.options.ModelID, p.options.ConfigOptions); err != nil {
		return fail(err)
	}
	id := stringValue(state, "sessionFile")
	canResume := id != ""
	if id == "" {
		id = stringValue(state, "sessionId")
	}
	if id == "" {
		return fail(errors.New("Pi did not return a native session identity"))
	}
	if resumeID != "" {
		if !sameDirectory(filepath.Clean(resumeID), filepath.Clean(id)) {
			return fail(errors.New("Pi loaded a different native session identity"))
		}
		if !p.options.SuppressReplay {
			messages, err := p.call(ctx, "get_messages", nil)
			if err != nil {
				return fail(err)
			}
			if values, ok := messages["messages"].([]any); ok {
				for _, raw := range values {
					message, _ := raw.(map[string]any)
					role := stringValue(message, "role")
					text := piText(message["content"])
					if text == "" {
						continue
					}
					kind := "assistant_message"
					if role == "user" {
						kind = "user_message"
					} else if role != "assistant" {
						continue
					}
					if err = p.publish(kind, text, nil); err != nil {
						return fail(err)
					}
				}
			}
		}
	}
	return id, Capabilities{Prompt: true, Interrupt: true, Resume: canResume}, nil
}

func (p *Pi) call(ctx context.Context, command string, fields map[string]any) (map[string]any, error) {
	p.mu.Lock()
	p.next++
	id := fmt.Sprintf("pi-command-%d", p.next)
	ch := make(chan piResponse, 1)
	p.pending[id] = piPending{command: command, ch: ch}
	w := p.wire
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.pending, id); p.mu.Unlock() }()
	if w == nil {
		return nil, errors.New("Pi RPC process is not open")
	}
	request := map[string]any{"type": command, "id": id}
	for key, value := range fields {
		request[key] = value
	}
	submitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := w.sendContext(submitCtx, request); err != nil {
		return nil, err
	}
	select {
	case response := <-ch:
		return response.data, response.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.Done():
		return nil, errors.New("Pi process disconnected before its command response")
	}
}

func (p *Pi) Prompt(ctx context.Context, text string) error {
	completion, err := p.StartPrompt(ctx, text)
	if err != nil {
		return err
	}
	return <-completion
}

// A Pi prompt response is a submission barrier, not the end of model work.
func (p *Pi) StartPrompt(ctx context.Context, text string) (<-chan error, error) {
	return p.startPromptInput(ctx, PromptInput{Text: text})
}
func (p *Pi) startPromptInput(ctx context.Context, input PromptInput) (<-chan error, error) {
	images, err := promptImages(input.Attachments)
	if err != nil {
		return nil, err
	}
	params := map[string]any{"message": attachedText(input.Text, input.Attachments, false)}
	if len(images) > 0 {
		params["images"] = images
	}
	p.mu.Lock()
	if p.closed || p.wire == nil {
		p.mu.Unlock()
		return nil, errors.New("Pi session is not open")
	}
	if p.failure != nil {
		err := p.failure
		p.mu.Unlock()
		return nil, err
	}
	if p.turnDone != nil {
		p.mu.Unlock()
		return nil, errors.New("Pi is already running a prompt")
	}
	done := make(chan error, 1)
	p.turnDone = done
	p.runErr = nil
	w := p.wire
	p.mu.Unlock()
	cleanup := func() {
		p.mu.Lock()
		if p.turnDone == done {
			p.turnDone = nil
		}
		p.mu.Unlock()
	}
	submitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	result, err := p.call(submitCtx, "prompt", params)
	cancel()
	if err != nil {
		cleanup()
		return nil, err
	}
	completion := make(chan error, 1)
	if stringValue(result, "disposition") == "handled" {
		cleanup()
		completion <- nil
		return completion, nil
	}
	go func() {
		var result error
		select {
		case result = <-done:
		case <-w.Done():
			result = w.diagnosticError(errors.New("Pi process disconnected before agent_settled"))
		case <-ctx.Done():
			interruptCtx, interruptCancel := context.WithTimeout(context.Background(), 5*time.Second)
			result = errors.Join(ctx.Err(), p.Interrupt(interruptCtx))
			interruptCancel()
		}
		cleanup()
		completion <- result
	}()
	return completion, nil
}

func (p *Pi) Interrupt(ctx context.Context) error {
	p.mu.Lock()
	active := p.turnDone != nil
	p.mu.Unlock()
	if !active {
		return errNoActiveNativeTurn
	}
	_, err := p.call(ctx, "abort", nil)
	return err
}
func (p *Pi) Permission(context.Context, string, string) error {
	return errors.New("Pi RPC has no universal permission boundary; configure its local tool/extension policy")
}
func (p *Pi) Close() error {
	p.mu.Lock()
	p.closed = true
	w := p.wire
	p.mu.Unlock()
	if w != nil {
		return w.Close()
	}
	return nil
}
func (p *Pi) publish(kind, text string, data map[string]any) error {
	err := p.emit(kind, text, data)
	if err != nil {
		p.mu.Lock()
		p.failure = err
		done := p.turnDone
		p.mu.Unlock()
		if done != nil {
			select {
			case done <- err:
			default:
			}
		}
	}
	return err
}
func (p *Pi) onExit(err error) {
	p.mu.Lock()
	closed := p.closed
	done := p.turnDone
	if !closed {
		p.failure = fmt.Errorf("Pi process exited: %w", err)
	}
	p.mu.Unlock()
	if done != nil {
		select {
		case done <- fmt.Errorf("Pi process exited before run completion: %w", err):
		default:
		}
	}
	if !closed && classifyAccountFailure(err, "", false) == nil {
		_ = p.publish("error", "Pi process exited; reopen or resume its native session file.", nil)
		_ = p.publish("status", "", map[string]any{"status": "interrupted"})
	}
}

func (p *Pi) onMessage(message map[string]any) {
	switch stringValue(message, "type") {
	case "response":
		id, cmd := stringValue(message, "id"), stringValue(message, "command")
		success := boolValue(message, "success")
		var ch chan piResponse
		p.mu.Lock()
		if id != "" {
			ch = p.pending[id].ch
		} else if !success && (cmd != "" || len(p.pending) == 1) {
			// Pi can omit the request ID on failed responses.
			for _, entry := range p.pending {
				if cmd != "" && entry.command != cmd {
					continue
				}
				if ch != nil {
					ch = nil
					break
				}
				ch = entry.ch
			}
		}
		p.mu.Unlock()
		if ch != nil {
			response := piResponse{data: objectValue(message, "data")}
			if !success {
				detail := stringValue(message, "error")
				response.err = classifiedNativeError(message, detail, fmt.Errorf("Pi %s: %s", cmd, detail))
			}
			select {
			case ch <- response:
			default:
			}
		} else if !success {
			_ = p.publish("error", "Pi reported an uncorrelated failed RPC response.", nil)
		}
	case "turn_end", "agent_end":
		p.recordTurnError(message)
		if final := objectValue(message, "message"); final != nil {
			p.recordTurnError(final)
		}
		if messages, ok := message["messages"].([]any); ok {
			for _, value := range messages {
				if m, ok := value.(map[string]any); ok {
					p.recordTurnError(m)
				}
			}
		}
		if stringValue(message, "type") == "agent_end" && !boolValue(message, "willRetry") {
			p.mu.Lock()
			done, err := p.turnDone, p.runErr
			p.mu.Unlock()
			if done != nil {
				select {
				case done <- err:
				default:
				}
			}
		}
	case "message_update":
		p.recordTurnError(objectValue(message, "message"))
		p.recordTurnError(objectValue(message, "assistantMessageEvent"))
		event := objectValue(message, "assistantMessageEvent")
		if stringValue(event, "type") == "text_delta" {
			_ = p.publish("assistant_delta", stringValue(event, "delta"), nil)
		}
	case "message_end":
		final := objectValue(message, "message")
		if stringValue(final, "role") == "assistant" {
			if stringValue(final, "stopReason") == "error" || stringValue(final, "errorMessage") != "" {
				p.recordTurnError(final)
			} else {
				p.mu.Lock()
				p.runErr = nil
				p.mu.Unlock()
				text := piText(final["content"])
				if text != "" {
					_ = p.publish("assistant_message", text, nil)
				}
			}
		}
	case "tool_execution_start":
		_ = p.publish("tool_call", stringValue(message, "toolName"), message)
	case "tool_execution_end":
		_ = p.publish("tool_result", stringValue(message, "toolName"), message)
	case "auto_retry_end":
		if !boolValue(message, "success") {
			p.mu.Lock()
			p.runErr = fmt.Errorf("Pi: %s", stringValue(message, "finalError"))
			p.mu.Unlock()
		}
	case "agent_settled":
		p.mu.Lock()
		done, err := p.turnDone, p.runErr
		p.mu.Unlock()
		if boolValue(message, "aborted") {
			err = nil
		}
		if done != nil {
			select {
			case done <- err:
			default:
			}
		}
	case "extension_error":
		_ = p.publish("error", stringValue(message, "error"), nil)
	case "extension_ui_request":
		method := stringValue(message, "method")
		if method == "select" || method == "confirm" || method == "input" || method == "editor" {
			p.mu.Lock()
			w := p.wire
			p.mu.Unlock()
			if w != nil {
				_ = w.Send(map[string]any{"type": "extension_ui_response", "id": message["id"], "cancelled": true})
			}
			_ = p.publish("notice", "Pi extension requested unsupported interactive UI ("+method+"); the dialog was cancelled without granting permission.", nil)
		} else if method == "notify" {
			_ = p.publish("notice", stringValue(message, "message"), nil)
		}
	}
}

func piText(content any) string {
	if text, ok := content.(string); ok {
		return text
	}
	values, _ := content.([]any)
	text := ""
	for _, raw := range values {
		value, _ := raw.(map[string]any)
		if stringValue(value, "type") == "text" {
			text += stringValue(value, "text")
		}
	}
	return text
}

func (p *Pi) recordTurnError(message map[string]any) {
	if role := stringValue(message, "role"); role != "" && role != "assistant" {
		return
	}
	detail := stringValue(message, "errorMessage")
	if detail == "" && stringValue(message, "stopReason") == "error" {
		detail = "provider failed"
	}
	if detail != "" {
		cause := fmt.Errorf("Pi: %s", detail)
		err := classifiedNativeError(message, detail, cause)
		if modelUnavailable(err) && (piText(message["content"]) != "" || len(arrayValue(message, "content")) > 0) {
			err = cause
		}
		p.mu.Lock()
		p.runErr = err
		p.mu.Unlock()
		if !modelUnavailable(err) {
			_ = p.publish("error", detail, nil)
		}
	}
}
