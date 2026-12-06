package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Codex uses the public app-server protocol. It never touches Desktop or native databases.
type Codex struct {
	autoApprove     bool
	hadAutoApprove  bool
	profile         HarnessConfig
	cwd             string
	emit            Emit
	mu              sync.Mutex
	wire            *Wire
	nativeID        string
	turnID          string
	turnDone        chan error
	earlyTurns      map[string]error
	permissions     map[string]codexPermission
	requestSequence uint64
	closed          bool
	failure         error
	options         SessionOptions
}

type codexPermission struct {
	id        any
	responses map[string]any
}

func NewCodex(profile HarnessConfig, cwd string, emit Emit) (Adapter, error) {
	if emit == nil {
		return nil, errors.New("Codex event sink is required")
	}
	return &Codex{profile: profile, cwd: cwd, emit: emit, earlyTurns: map[string]error{}, permissions: map[string]codexPermission{}}, nil
}

func (c *Codex) Open(ctx context.Context, resumeID string) (string, Capabilities, error) {
	startupTimeout, err := c.profile.startupTimeout()
	if err != nil {
		return "", Capabilities{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	c.mu.Lock()
	if c.wire != nil || c.closed {
		c.mu.Unlock()
		return "", Capabilities{}, errors.New("Codex adapter already opened or closed")
	}
	c.mu.Unlock()
	w, err := StartWire(c.profile, c.cwd, c.onMessage, c.onExit)
	if err != nil {
		return "", Capabilities{}, err
	}
	c.mu.Lock()
	c.wire = w
	c.mu.Unlock()
	fail := func(err error) (string, Capabilities, error) { return "", Capabilities{}, errors.Join(err, c.Close()) }
	if _, err = w.Call(ctx, "initialize", map[string]any{"clientInfo": map[string]any{"name": "ai_builder_agent_platform", "title": "AI Builder", "version": "1"}}); err != nil {
		return fail(err)
	}
	if err = w.Send(map[string]any{"method": "initialized", "params": map[string]any{}}); err != nil {
		return fail(err)
	}
	method := "thread/start"
	if _, err = c.selectedConfig(ctx, c.options.ModelID, c.options.ConfigOptions); err != nil {
		return fail(err)
	}
	params := map[string]any{"cwd": c.cwd}
	c.mu.Lock()
	if c.autoApprove {
		params["approvalPolicy"] = "never"
		params["sandbox"] = "danger-full-access"
	} else if c.hadAutoApprove {
		params["approvalPolicy"] = "on-request"
		params["sandbox"] = "workspace-write"
	}
	c.mu.Unlock()
	if c.options.ModelID != "" {
		if err = requireCodexModel(ctx, w, c.options.ModelID); err != nil {
			return fail(err)
		}
		params["model"] = c.options.ModelID
	}
	if resumeID != "" {
		if _, err = readCodexThread(ctx, w, resumeID, c.cwd, c.options.ProjectID != ""); err != nil {
			return fail(err)
		}
		method = "thread/resume"
		params["threadId"] = resumeID
	}
	result, err := w.Call(ctx, method, params)
	if err != nil {
		return fail(err)
	}
	thread := objectValue(result, "thread")
	if model := stringValue(result, "model"); c.options.ModelID == "" && validateModelID(model) == nil {
		c.options.ModelID = model
	}
	id := stringValue(thread, "id")
	if id == "" {
		return fail(errors.New("Codex did not return a native thread ID"))
	}
	if resumeID != "" {
		if id != resumeID {
			return fail(errors.New("Codex resumed a different native thread identity"))
		}
		if _, err = validateNativeDirectory(c.cwd, stringValue(thread, "cwd"), c.options.ProjectID != ""); err != nil {
			return fail(err)
		}
	}
	c.mu.Lock()
	c.nativeID = id
	c.mu.Unlock()
	if resumeID != "" && !c.options.SuppressReplay {
		if turns, ok := thread["turns"].([]any); ok {
			for _, value := range turns {
				turn, _ := value.(map[string]any)
				if items, ok := turn["items"].([]any); ok {
					for _, raw := range items {
						item, _ := raw.(map[string]any)
						if stringValue(item, "type") == "agentMessage" {
							if err = c.publish("assistant_message", stringValue(item, "text"), nil); err != nil {
								return fail(err)
							}
						}
						if stringValue(item, "type") == "userMessage" {
							var text string
							if content, ok := item["content"].([]any); ok {
								for _, raw := range content {
									part, _ := raw.(map[string]any)
									if stringValue(part, "type") == "text" {
										text += stringValue(part, "text")
									}
								}
							}
							if text != "" {
								if err = c.publish("user_message", text, nil); err != nil {
									return fail(err)
								}
							}
						}
					}
				}
			}
		} else {
			if err = c.publish("notice", "Native Codex thread resumed. This response did not include older messages; native context remains owned by Codex.", nil); err != nil {
				return fail(err)
			}
		}
	}
	return id, Capabilities{Prompt: true, Interrupt: true, Permissions: true, Resume: true}, nil
}

func (c *Codex) Prompt(ctx context.Context, text string) error {
	completion, err := c.StartPrompt(ctx, text)
	if err != nil {
		return err
	}
	return <-completion
}

// StartPrompt returns only after turn/start has supplied its native turn ID.
// Runtime can then dispatch a following interrupt without racing submission.
func (c *Codex) StartPrompt(ctx context.Context, text string) (<-chan error, error) {
	return c.StartMessage(ctx, text, "", nil)
}

func (c *Codex) StartMessage(ctx context.Context, text, modelID string, skillIDs []string) (<-chan error, error) {
	return c.StartConfiguredMessage(ctx, text, modelID, skillIDs, nil)
}

func (c *Codex) StartConfiguredMessage(ctx context.Context, text, modelID string, skillIDs []string, selected map[string]string) (<-chan error, error) {
	return c.StartInput(ctx, PromptInput{Text: text, ModelID: modelID, SkillIDs: skillIDs, ConfigOptions: selected})
}
func (c *Codex) StartInput(ctx context.Context, prompt PromptInput) (<-chan error, error) {
	text, modelID, skillIDs, selected := prompt.Text, prompt.ModelID, prompt.SkillIDs, prompt.ConfigOptions
	c.mu.Lock()
	if c.closed || c.wire == nil || c.nativeID == "" {
		c.mu.Unlock()
		return nil, errors.New("Codex session is not open")
	}
	if c.failure != nil {
		err := c.failure
		c.mu.Unlock()
		return nil, err
	}
	if c.turnDone != nil {
		c.mu.Unlock()
		return nil, errors.New("Codex is already running a turn")
	}
	done := make(chan error, 1)
	c.turnDone = done
	c.turnID = ""
	c.earlyTurns = map[string]error{}
	w, id := c.wire, c.nativeID
	c.mu.Unlock()
	cleanup := func() {
		c.mu.Lock()
		if c.turnDone == done {
			c.turnDone = nil
			c.turnID = ""
			c.permissions = map[string]codexPermission{}
		}
		c.mu.Unlock()
	}
	submitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	if selected == nil {
		c.mu.Lock()
		selected = cloneSelections(c.options.ConfigOptions)
		c.mu.Unlock()
	}
	effort, err := c.selectedConfig(submitCtx, modelID, selected)
	if err != nil {
		cancel()
		cleanup()
		return nil, err
	}
	if err := requireCodexModel(submitCtx, w, modelID); err != nil {
		cancel()
		cleanup()
		return nil, err
	}
	input, err := codexInput(submitCtx, w, c.cwd, text, skillIDs)
	if err != nil {
		cancel()
		cleanup()
		return nil, err
	}
	input = append(codexAttachmentInput(c.cwd, prompt), input[1:]...)
	params := map[string]any{"threadId": id, "input": input}
	c.mu.Lock()
	if c.autoApprove {
		params["approvalPolicy"] = "never"
		params["sandboxPolicy"] = map[string]any{"type": "dangerFullAccess"}
	} else if c.hadAutoApprove {
		params["approvalPolicy"] = "on-request"
		params["sandboxPolicy"] = map[string]any{"type": "workspaceWrite"}
	}
	c.mu.Unlock()
	if modelID != "" {
		params["model"] = modelID
	}
	if effort != "" {
		params["effort"] = effort
	}
	result, err := w.Call(submitCtx, "turn/start", params)
	cancel()
	if err != nil {
		cleanup()
		if modelID != "" || selected != nil {
			return nil, configurationFailure(err, NativeConfigResult{State: "unknown"})
		}
		return nil, err
	}
	turnID := stringValue(objectValue(result, "turn"), "id")
	if turnID == "" {
		cleanup()
		return nil, errors.New("Codex did not return the active turn ID")
	}
	c.mu.Lock()
	if modelID != "" {
		c.options.ModelID = modelID
	}
	if len(selected) > 0 {
		c.options.ConfigOptions = cloneSelections(selected)
	}
	c.turnID = turnID
	early, completed := c.earlyTurns[turnID]
	c.mu.Unlock()
	completion := make(chan error, 1)
	go func() {
		var result error
		if completed {
			result = early
		} else {
			select {
			case result = <-done:
			case <-w.Done():
				result = w.diagnosticError(errors.New("Codex process disconnected before completing the turn"))
			case <-ctx.Done():
				interruptCtx, interruptCancel := context.WithTimeout(context.Background(), 5*time.Second)
				result = errors.Join(ctx.Err(), c.Interrupt(interruptCtx))
				interruptCancel()
			}
		}
		cleanup()
		if result != nil && (modelID != "" || selected != nil) {
			c.mu.Lock()
			actual := confirmedNativeConfig(c.options.ModelID, c.options.ConfigOptions)
			c.mu.Unlock()
			result = configurationFailure(result, actual)
		}
		completion <- result
	}()
	return completion, nil
}

func (c *Codex) Interrupt(ctx context.Context) error {
	c.mu.Lock()
	w, id, turnID, active := c.wire, c.nativeID, c.turnID, c.turnDone != nil
	c.mu.Unlock()
	if !active {
		return errors.New("Codex has no active turn to interrupt")
	}
	if turnID == "" {
		return errors.New("Codex turn is still starting; retry interrupt shortly")
	}
	_, err := w.Call(ctx, "turn/interrupt", map[string]any{"threadId": id, "turnId": turnID})
	return err
}

func (c *Codex) Permission(_ context.Context, requestID, optionID string) error {
	c.mu.Lock()
	permission, ok := c.permissions[requestID]
	w := c.wire
	if !ok {
		c.mu.Unlock()
		return errors.New("Codex permission request is no longer pending")
	}
	response, ok := permission.responses[optionID]
	if !ok {
		c.mu.Unlock()
		return errors.New("Codex permission option was not offered")
	}
	delete(c.permissions, requestID)
	c.mu.Unlock()
	if err := w.Reply(permission.id, response, nil); err != nil {
		c.mu.Lock()
		if !c.closed && c.turnDone != nil {
			c.permissions[requestID] = permission
		}
		c.mu.Unlock()
		return err
	}
	c.mu.Lock()
	remaining := len(c.permissions)
	c.mu.Unlock()
	if err := c.publish("permission_resolved", "", map[string]any{"requestId": requestID}); err != nil {
		return err
	}
	if remaining == 0 {
		return c.publish("status", "", map[string]any{"status": "running"})
	}
	return nil
}

func (c *Codex) HasPendingPermissions() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.permissions) > 0
}

func (c *Codex) Close() error {
	c.mu.Lock()
	c.closed = true
	w := c.wire
	c.mu.Unlock()
	if w != nil {
		return w.Close()
	}
	return nil
}

func (c *Codex) publish(kind, text string, data map[string]any) error {
	err := c.emit(kind, text, data)
	if err != nil {
		c.mu.Lock()
		c.failure = err
		done := c.turnDone
		c.mu.Unlock()
		if done != nil {
			select {
			case done <- err:
			default:
			}
		}
	}
	return err
}

func (c *Codex) onExit(err error) {
	c.mu.Lock()
	closed := c.closed
	done := c.turnDone
	if !closed {
		c.failure = fmt.Errorf("Codex process exited: %w", err)
	}
	c.mu.Unlock()
	if done != nil {
		select {
		case done <- fmt.Errorf("Codex process exited before turn completion: %w", err):
		default:
		}
	}
	if !closed && classifyAccountFailure(err, "", false) == nil {
		_ = c.publish("error", "Codex process exited; reopen or resume its native thread.", nil)
		_ = c.publish("status", "", map[string]any{"status": "interrupted"})
	}
}

func (c *Codex) onMessage(message map[string]any) {
	method := stringValue(message, "method")
	params := objectValue(message, "params")
	c.mu.Lock()
	nativeID := c.nativeID
	c.mu.Unlock()
	if threadID := stringValue(params, "threadId"); nativeID != "" && threadID != "" && threadID != nativeID {
		return
	}
	if id, request := message["id"]; request && method != "" {
		if method == "item/commandExecution/requestApproval" || method == "item/fileChange/requestApproval" {
			c.approval(id, params, false)
			return
		}
		if method == "item/permissions/requestApproval" {
			c.approval(id, params, true)
			return
		}
		c.mu.Lock()
		w := c.wire
		c.mu.Unlock()
		if w != nil {
			_ = w.Reply(id, nil, map[string]any{"code": -32601, "message": "AI Builder does not support this native server request: " + method})
		}
		_ = c.publish("notice", "Unsupported Codex interaction: "+method+". No permission was granted.", nil)
		return
	}
	switch method {
	case "turn/started":
		c.mu.Lock()
		if c.turnDone != nil && c.turnID == "" {
			c.turnID = stringValue(objectValue(params, "turn"), "id")
		}
		c.mu.Unlock()
	case "turn/completed":
		turn := objectValue(params, "turn")
		turnID := stringValue(turn, "id")
		status := stringValue(turn, "status")
		var err error
		if status != "completed" && status != "interrupted" {
			detail := codexErrorText(objectValue(turn, "error"))
			if detail == "" {
				detail = "turn ended with status " + status
			}
			err = fmt.Errorf("Codex: %s", detail)
		}
		c.mu.Lock()
		done := c.turnDone
		if done != nil {
			if c.turnID == "" {
				c.earlyTurns[turnID] = err
			} else if c.turnID == turnID {
				select {
				case done <- err:
				default:
				}
			}
		}
		c.mu.Unlock()
	case "item/agentMessage/delta":
		_ = c.publish("assistant_delta", stringValue(params, "delta"), nil)
	case "item/started", "item/completed":
		item := objectValue(params, "item")
		kind := stringValue(item, "type")
		if kind == "agentMessage" {
			if method == "item/completed" {
				_ = c.publish("assistant_message", stringValue(item, "text"), nil)
			}
			return
		}
		if kind == "userMessage" {
			return
		}
		event := "tool_call"
		if method == "item/completed" {
			event = "tool_result"
		}
		_ = c.publish(event, kind, item)
	case "error":
		if boolValue(params, "willRetry") {
			_ = c.publish("notice", "Codex reported a recoverable error and will retry.", nil)
		} else {
			_ = c.publish("error", codexErrorText(objectValue(params, "error")), nil)
		}
	case "serverRequest/resolved":
		resolvedID := fmt.Sprint(params["requestId"])
		c.mu.Lock()
		var keys []string
		for key, pending := range c.permissions {
			if fmt.Sprint(pending.id) == resolvedID {
				keys = append(keys, key)
				delete(c.permissions, key)
			}
		}
		c.mu.Unlock()
		for _, key := range keys {
			_ = c.publish("permission_resolved", "", map[string]any{"requestId": key})
		}
	}
}

func (c *Codex) approval(id any, params map[string]any, scoped bool) {
	responses := map[string]any{}
	options := []any{}
	if scoped {
		requested := objectValue(params, "permissions")
		if requested == nil {
			requested = map[string]any{}
		}
		for _, choice := range []struct{ id, name, kind string }{{"grant-turn", "Allow for this turn", "allow_once"}, {"grant-session", "Allow for this session", "allow_always"}, {"deny", "Deny requested permissions", "reject_once"}} {
			scope := "turn"
			granted := requested
			if choice.id == "grant-session" {
				scope = "session"
			}
			if choice.id == "deny" {
				granted = map[string]any{}
			}
			responses[choice.id] = map[string]any{"permissions": granted, "scope": scope}
			options = append(options, map[string]any{"id": choice.id, "name": choice.name, "kind": choice.kind})
		}
	} else {
		available, hasAvailable := params["availableDecisions"].([]any)
		if !hasAvailable {
			available = []any{"accept", "acceptForSession", "decline", "cancel"}
		}
		for _, raw := range available {
			if obj, ok := raw.(map[string]any); ok {
				if amend, hasAmend := obj["acceptWithExecpolicyAmendment"]; hasAmend {
					responses["acceptWithAmendment"] = map[string]any{"decision": map[string]any{"acceptWithExecpolicyAmendment": amend}}
					options = append(options, map[string]any{"id": "acceptWithAmendment", "name": "Allow similar commands", "kind": "allow_always"})
				}
				continue
			}
			decision, ok := raw.(string)
			if !ok {
				continue
			}
			name, kind := "", ""
			switch decision {
			case "accept":
				name = "Allow once"
				kind = "allow_once"
			case "acceptForSession":
				name = "Allow for this session"
				kind = "allow_always"
			case "decline":
				name = "Decline"
				kind = "reject_once"
			case "cancel":
				name = "Cancel"
				kind = "reject_once"
			default:
				continue
			}
			responses[decision] = map[string]any{"decision": decision}
			options = append(options, map[string]any{"id": decision, "name": name, "kind": kind})
		}
	}
	c.mu.Lock()
	if response, ok := codexAutoApproveResponse(responses); c.autoApprove && ok {
		w := c.wire
		c.mu.Unlock()
		_ = w.Reply(id, response, nil)
		return
	}
	c.requestSequence++
	key := fmt.Sprintf("codex-approval-%d", c.requestSequence)
	w := c.wire
	c.mu.Unlock()
	if len(options) == 0 {
		if w != nil {
			_ = w.Reply(id, nil, map[string]any{"code": -32601, "message": "No supported approval decisions were offered"})
		}
		_ = c.publish("error", "Codex offered approval decisions this client cannot represent.", nil)
		return
	}
	title := normalizePermissionTitle(stringValue(params, "reason"))
	if title == "" {
		title = normalizePermissionTitle(stringValue(params, "command"))
	}
	if title == "" {
		title = "Codex requests permission"
	}
	_ = c.publish("permission_request", "", map[string]any{"requestId": key, "title": title, "options": options, "details": params})
	_ = c.publish("status", "", map[string]any{"status": "waiting_permission"})
	p := codexPermission{id: id, responses: responses}
	c.mu.Lock()
	response, allowed := codexAutoApproveResponse(responses)
	if !c.autoApprove || !allowed {
		c.permissions[key] = p
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	if err := w.Reply(id, response, nil); err != nil {
		c.mu.Lock()
		c.permissions[key] = p
		c.mu.Unlock()
		_ = c.publish("error", err.Error(), nil)
		return
	}
	_ = c.publish("permission_resolved", "", map[string]any{"requestId": key})
	c.mu.Lock()
	remaining := len(c.permissions)
	c.mu.Unlock()
	if remaining == 0 {
		_ = c.publish("status", "", map[string]any{"status": "running"})
	}
}

func codexAutoApproveResponse(responses map[string]any) (any, bool) {
	for _, option := range []string{"acceptForSession", "acceptWithAmendment", "accept", "grant-session", "grant-turn"} {
		if response, ok := responses[option]; ok {
			return response, true
		}
	}
	return nil, false
}
func (c *Codex) SetAutoApprove(ctx context.Context, enabled bool) (resolved int, remaining int, err error) {
	type pendingReply struct {
		key        string
		permission codexPermission
	}
	toReply := []pendingReply{}
	c.mu.Lock()
	c.autoApprove = enabled
	if enabled {
		c.hadAutoApprove = true
		for key, p := range c.permissions {
			_, allowed := codexAutoApproveResponse(p.responses)
			if allowed {
				toReply = append(toReply, pendingReply{key, p})
				delete(c.permissions, key)
			}
		}
	}
	remaining = len(c.permissions)
	wire := c.wire
	c.mu.Unlock()
	// Keep unsent requests available for a retry if the pipe or event sink fails.
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, item := range toReply {
			c.permissions[item.key] = item.permission
		}
		remaining = len(c.permissions)
	}()
	for len(toReply) > 0 {
		item := toReply[0]
		if err = ctx.Err(); err != nil {
			return
		}
		response, _ := codexAutoApproveResponse(item.permission.responses)
		if err = wire.Reply(item.permission.id, response, nil); err != nil {
			return
		}
		toReply = toReply[1:]
		resolved++
		if err = c.publish("permission_resolved", "", map[string]any{"requestId": item.key}); err != nil {
			return
		}
	}
	return
}

// Preserve structured provider codes even when the human message is generic.
func codexErrorText(value map[string]any) string {
	if len(value) == 0 {
		return ""
	}
	raw, _ := json.Marshal(value)
	return string(raw)
}
