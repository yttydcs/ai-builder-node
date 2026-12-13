package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

// Codex uses the public app-server protocol. It never touches Desktop or native databases.
type Codex struct {
	modelFallbackState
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
	published chan struct{}
}

type codexPermissionSettings struct {
	approvalPolicy string
	sandbox        string
	sandboxType    string
}

var codexPermissionModes = map[string]codexPermissionSettings{
	"read_only":       {"on-request", "read-only", "readOnly"},
	"workspace_write": {"on-request", "workspace-write", "workspaceWrite"},
	"full_access":     {"never", "danger-full-access", "dangerFullAccess"},
}

func (c *Codex) permissionSettings(mode string) codexPermissionSettings {
	if mode != "" {
		return codexPermissionModes[mode]
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.autoApprove {
		return codexPermissionModes["full_access"]
	}
	if c.hadAutoApprove {
		return codexPermissionModes["workspace_write"]
	}
	return codexPermissionSettings{}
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
	requestedModel := c.options.ModelID
	permissionMode := c.options.ConfigOptions[codexPermissionMode]
	effective, choices, dropped, err := c.turnConfig(ctx, requestedModel, c.options.ConfigOptions)
	fallback := requestedModel != "" && modelUnavailable(err)
	if err != nil && !fallback {
		return fail(err)
	}
	if fallback {
		actual, err := c.fallbackConfig(ctx, requestedModel, permissionMode)
		if err != nil {
			return fail(err)
		}
		c.options.ModelID, c.options.ConfigOptions = actual.ModelID, actual.ConfigOptions
	} else {
		c.options.ConfigOptions = choices
	}
	params := map[string]any{"cwd": c.cwd}
	if settings := c.permissionSettings(permissionMode); settings.approvalPolicy != "" {
		params["approvalPolicy"] = settings.approvalPolicy
		params["sandbox"] = settings.sandbox
	}
	if c.options.ModelID != "" {
		params["model"] = c.options.ModelID
	}
	if resumeID != "" {
		if _, err = readCodexThread(ctx, w, resumeID, c.cwd, c.options.ProjectID != ""); err != nil {
			return fail(err)
		}
		method = "thread/resume"
		params["threadId"] = resumeID
	}
	applyEffort := func() {
		if effort := c.options.ConfigOptions["reasoning_effort"]; effort != "" {
			params["config"] = map[string]any{"model_reasoning_effort": effort}
		} else {
			delete(params, "config")
		}
	}
	applyEffort()
	result, err := w.Call(ctx, method, params)
	if err != nil && !fallback && modelUnavailable(err) {
		if requestedModel == "" {
			models, listErr := readCodexModels(ctx, w)
			if listErr != nil {
				return fail(listErr)
			}
			requestedModel, _ = codexEffectiveDefaultModel(ctx, w, c.cwd, models)
		}
		actual, fallbackErr := c.fallbackConfig(ctx, requestedModel, permissionMode)
		if fallbackErr != nil {
			return fail(fallbackErr)
		}
		fallback = true
		c.options.ModelID, c.options.ConfigOptions = actual.ModelID, actual.ConfigOptions
		params["model"] = actual.ModelID
		applyEffort()
		result, err = w.Call(ctx, method, params)
	}
	if err != nil {
		return fail(err)
	}
	thread := objectValue(result, "thread")
	if fallback || len(dropped) > 0 {
		actualModel := stringValue(result, "model")
		if actualModel == "" || (c.options.ModelID != "" && actualModel != c.options.ModelID) || (effective != "" && !fallback && actualModel != effective) {
			return fail(errors.New("Codex did not confirm the requested fallback model"))
		}
		actual := codexEffectiveConfig(actualModel, permissionMode, result)
		if actual.State != "confirmed" {
			return fail(errors.New("Codex returned invalid fallback settings"))
		}
		c.options.ModelID, c.options.ConfigOptions = actual.ModelID, actual.ConfigOptions
		if fallback {
			c.recordModelFallback(requestedModel, actual)
		} else {
			c.recordOptionsFallback(dropped, actual)
		}
	} else if model := stringValue(result, "model"); c.options.ModelID == "" && validateModelID(model) == nil {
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
	return id, Capabilities{Prompt: true, Interrupt: true, Permissions: true, Resume: true, Steer: true}, nil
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
	return c.startInput(ctx, prompt, true, nil)
}

func (c *Codex) retryDefaultInput(ctx context.Context, prompt PromptInput) (<-chan error, error) {
	rejected := prompt.ModelID
	if rejected == "" {
		c.mu.Lock()
		rejected = c.options.ModelID
		c.mu.Unlock()
	}
	actual, err := c.fallbackConfig(ctx, rejected, prompt.ConfigOptions[codexPermissionMode])
	if err != nil {
		return nil, err
	}
	prompt.ModelID, prompt.ConfigOptions = actual.ModelID, actual.ConfigOptions
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var applied NativeConfigResult
	done, err := c.startInput(ctx, prompt, false, &applied)
	if err == nil {
		c.recordModelFallback(rejected, applied)
	}
	return done, err
}

// An accepted request confirms its explicit permission override. The effective
// effort still requires a value reported by the native response.
func codexEffectiveConfig(model, permissionMode string, response map[string]any) NativeConfigResult {
	turn := objectValue(response, "turn")
	if reported := stringValue(response, "model"); reported != "" {
		model = reported
	} else if reported := stringValue(turn, "model"); reported != "" {
		model = reported
	}
	effort := stringValue(response, "reasoningEffort")
	if effort == "" {
		effort = stringValue(turn, "reasoningEffort")
	}
	confirmedEffort := validConfigIdentity(effort)
	if !confirmedEffort && permissionMode == "" {
		return confirmedNativeConfig(model, nil)
	}
	choices := map[string]string{}
	if confirmedEffort {
		choices["reasoning_effort"] = effort
	}
	if permissionMode != "" {
		choices[codexPermissionMode] = permissionMode
	}
	return confirmedNativeConfig(model, choices)
}

func (c *Codex) startInput(ctx context.Context, prompt PromptInput, allowModelFallback bool, confirmation *NativeConfigResult) (<-chan error, error) {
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
	if selected == nil {
		selected = cloneSelections(c.options.ConfigOptions)
	} else if mode := c.options.ConfigOptions[codexPermissionMode]; selected[codexPermissionMode] == "" && mode != "" {
		selected = cloneSelections(selected)
		selected[codexPermissionMode] = mode
	}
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
	requestedModel := modelID
	permissionMode := selected[codexPermissionMode]
	effective, selected, dropped, err := c.turnConfig(submitCtx, modelID, selected)
	fallback := allowModelFallback && requestedModel != "" && modelUnavailable(err)
	if fallback {
		actual, defaultErr := c.fallbackConfig(submitCtx, requestedModel, permissionMode)
		err = defaultErr
		effective, modelID, selected = actual.ModelID, actual.ModelID, actual.ConfigOptions
	}
	if err != nil {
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
	if settings := c.permissionSettings(permissionMode); settings.approvalPolicy != "" {
		params["approvalPolicy"] = settings.approvalPolicy
		params["sandboxPolicy"] = map[string]any{"type": settings.sandboxType}
	}
	if modelID != "" {
		params["model"] = modelID
	}
	if effort := selected["reasoning_effort"]; effort != "" {
		params["effort"] = effort
	}
	result, err := w.Call(submitCtx, "turn/start", params)
	if err != nil && !fallback && selected["reasoning_effort"] != "" && nativeOptionUnavailable(err) {
		// The account may narrow its entitlements after model/list. Let the
		// native turn select the effort when its advertised choice is rejected.
		if !slices.Contains(dropped, "reasoning_effort") {
			dropped = append(dropped, "reasoning_effort")
		}
		rejectedEffort := selected["reasoning_effort"]
		actual, defaultErr := c.defaultConfig(submitCtx, effective, permissionMode)
		if defaultErr != nil {
			err = defaultErr
		} else {
			selected = actual.ConfigOptions
			if effort := selected["reasoning_effort"]; effort != "" {
				params["effort"] = effort
			} else {
				delete(params, "effort")
			}
			if selected["reasoning_effort"] != rejectedEffort {
				result, err = w.Call(submitCtx, "turn/start", params)
			}
		}
	}
	cancel()
	if err != nil {
		cleanup()
		if fallback && modelUnavailable(err) {
			return nil, configurationFailure(errors.New("Codex rejected the fallback model"), NativeConfigResult{State: "unknown"})
		}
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
	actual := codexEffectiveConfig(effective, permissionMode, result)
	if confirmation != nil {
		*confirmation = actual
	}
	c.mu.Lock()
	if modelID != "" && actual.ModelID != "" {
		c.options.ModelID = actual.ModelID
	}
	if fallback || len(dropped) > 0 || confirmation != nil {
		c.options.ConfigOptions = actual.ConfigOptions
	} else if selected != nil {
		c.options.ConfigOptions = cloneSelections(selected)
		if effort := actual.ConfigOptions["reasoning_effort"]; effort != "" {
			c.options.ConfigOptions["reasoning_effort"] = effort
		}
	}
	if fallback {
		c.recordModelFallback(requestedModel, actual)
	} else if len(dropped) > 0 {
		c.recordOptionsFallback(dropped, actual)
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
			result = configurationFailure(result, actual)
		}
		completion <- result
	}()
	return completion, nil
}

func (c *Codex) Steer(ctx context.Context, prompt PromptInput) error {
	c.mu.Lock()
	w, id, turnID, done := c.wire, c.nativeID, c.turnID, c.turnDone
	c.mu.Unlock()
	if done == nil || turnID == "" {
		return errNoActiveNativeTurn
	}
	input := codexAttachmentInput(c.cwd, prompt)
	steerCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	_, err := w.Call(steerCtx, "turn/steer", map[string]any{"threadId": id, "expectedTurnId": turnID, "input": input})
	if err != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.turnDone != done {
			return errNoActiveNativeTurn
		}
	}
	return err
}

func (c *Codex) Interrupt(ctx context.Context) error {
	c.mu.Lock()
	w, id, turnID, done := c.wire, c.nativeID, c.turnID, c.turnDone
	c.mu.Unlock()
	if done == nil {
		return errNoActiveNativeTurn
	}
	if turnID == "" {
		return errors.New("Codex turn is still starting; retry interrupt shortly")
	}
	_, err := w.Call(ctx, "turn/interrupt", map[string]any{"threadId": id, "turnId": turnID})
	if errors.Is(err, context.DeadlineExceeded) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.turnDone != done {
			return nil
		}
		return fmt.Errorf("Codex turn/interrupt timed out: %w", err)
	}
	return err
}

func (c *Codex) Permission(ctx context.Context, requestID, optionID string) error {
	c.mu.Lock()
	if published := c.permissions[requestID].published; published != nil {
		c.mu.Unlock()
		select {
		case <-published:
		case <-ctx.Done():
			return ctx.Err()
		}
		c.mu.Lock()
	}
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
	case "thread/tokenUsage/updated":
		usage := objectValue(params, "tokenUsage")
		if usage == nil {
			usage = objectValue(params, "token_usage")
		}
		counts := objectValue(usage, "last")
		if counts == nil {
			counts = objectValue(usage, "total")
		}
		data := map[string]any{}
		used := copyUsageCount(data, "usedTokens", counts, "totalTokens", "total_tokens")
		window := copyUsageCount(data, "contextWindow", usage, "modelContextWindow", "model_context_window")
		if used > 0 || window > 0 {
			if total, ok := data["usedTokens"]; ok {
				data["totalTokens"] = total
			}
			copyUsageCount(data, "inputTokens", counts, "inputTokens", "input_tokens")
			copyUsageCount(data, "cachedTokens", counts, "cachedInputTokens", "cached_input_tokens")
			copyUsageCount(data, "outputTokens", counts, "outputTokens", "output_tokens")
			_ = c.publish("context_usage", "", data)
		}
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
			err = classifiedNativeError(objectValue(turn, "error"), stringValue(objectValue(turn, "error"), "message"), fmt.Errorf("Codex: %s", detail))
			if modelUnavailable(err) {
				for _, item := range arrayValue(turn, "items") {
					value, _ := item.(map[string]any)
					if stringValue(value, "type") != "userMessage" {
						err = fmt.Errorf("Codex turn made progress before failing: %s", detail)
						break
					}
				}
			}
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
			fields := objectValue(params, "error")
			text := codexErrorText(fields)
			if !modelUnavailable(classifiedNativeError(fields, stringValue(fields, "message"), errors.New(text))) {
				_ = c.publish("error", text, nil)
			}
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
				if amend, hasAmend := obj["acceptWithExecpolicyAmendment"]; hasAmend && responses["acceptWithAmendment"] == nil {
					responses["acceptWithAmendment"] = map[string]any{"decision": map[string]any{"acceptWithExecpolicyAmendment": amend}}
					options = append(options, map[string]any{"id": "acceptWithAmendment", "name": "Allow similar commands", "kind": "allow_always"})
				}
				continue
			}
			decision, ok := raw.(string)
			if !ok || responses[decision] != nil {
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
	published := make(chan struct{})
	p := codexPermission{id: id, responses: responses, published: published}
	c.mu.Lock()
	c.permissions[key] = p
	c.mu.Unlock()
	_ = c.publish("permission_request", "", map[string]any{"requestId": key, "title": title, "options": options, "details": params})
	_ = c.publish("status", "", map[string]any{"status": "waiting_permission"})
	c.mu.Lock()
	close(published)
	if _, pending := c.permissions[key]; !pending {
		c.mu.Unlock()
		return
	}
	p.published = nil
	response, allowed := codexAutoApproveResponse(responses)
	if !c.autoApprove || !allowed {
		c.permissions[key] = p
		c.mu.Unlock()
		return
	}
	delete(c.permissions, key)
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
			if allowed && p.published == nil {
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
