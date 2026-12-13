package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
)

func normalizePermissionTitle(raw string) string {
	var b strings.Builder
	prevSpace := false
	for _, r := range strings.TrimSpace(raw) {
		if r == 0 || (unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t') {
			continue
		}
		if r == '\r' || r == '\n' || r == '\t' || r == ' ' {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		b.WriteRune(r)
		prevSpace = false
	}
	out := strings.TrimSpace(b.String())
	runes := []rune(out)
	if len(runes) > 2000 {
		out = string(runes[:2000]) + "…"
	}
	return out
}

type acpPermission struct {
	published chan struct{}
	rpcID     any
	options   map[string]string
	ordered   []acpPermissionOption
}
type acpPermissionOption struct{ nativeOptionID, kind string }

type ACP struct {
	historicalModel string
	modelFallbackState
	onCatalogUpdate func()
	defaultConfig   NativeConfigResult
	modelDefaults   map[string]map[string]string
	defaultSchema   []NativeConfigOption
	autoApprove     bool
	profile         HarnessConfig
	cwd             string
	emit            Emit
	wire            *Wire
	nativeID        string
	mu              sync.Mutex
	permissions     map[string]acpPermission
	permissionEpoch uint64
	closing         atomic.Bool
	options         SessionOptions
	models          []NativeModel
	tokens          []InputToken
	modelConfigID   string
	inspectionCaps  InspectionCapabilities
	configRevision  uint64
	configOptions   []NativeConfigOption
	imagePrompt     bool
	canClose        bool
	agentName       string
	configErr       error
}

func NewACP(profile HarnessConfig, cwd string, emit Emit) (Adapter, error) {
	if emit == nil {
		return nil, errors.New("ACP event sink is required")
	}
	return &ACP{profile: profile, cwd: cwd, emit: emit, permissions: map[string]acpPermission{}}, nil
}

func (a *ACP) Open(ctx context.Context, resume string) (string, Capabilities, error) {
	if a.closing.Load() {
		return "", Capabilities{}, errors.New("ACP adapter is closed")
	}
	startupTimeout, err := a.profile.startupTimeout()
	if err != nil {
		return "", Capabilities{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	ready := make(chan struct{})
	w, err := StartWire(a.profile, a.cwd, func(m map[string]any) { <-ready; a.receive(m) }, func(err error) {
		if !a.closing.Load() && classifyAccountFailure(err, "", false) == nil {
			_ = a.emit("error", "Harness process exited; native conversation may be resumable.", nil)
			_ = a.emit("status", "", map[string]any{"status": "interrupted"})
		}
	})
	if err != nil {
		return "", Capabilities{}, err
	}
	a.wire = w
	close(ready)
	initialized, err := w.Call(ctx, "initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{"fs": map[string]any{"readTextFile": false, "writeTextFile": false}, "terminal": false}, "clientInfo": map[string]any{"name": "ai-builder-node", "version": "1"}})
	if err != nil {
		_ = a.Close()
		return "", Capabilities{}, fmt.Errorf("ACP initialization (check local CLI startup, ACP flag and login): %w", err)
	}
	if version, ok := initialized["protocolVersion"].(float64); !ok || version != 1 {
		_ = a.Close()
		return "", Capabilities{}, errors.New("Harness did not negotiate ACP protocolVersion 1")
	}
	caps := Capabilities{Prompt: true, Interrupt: true, Permissions: true, Resume: boolValue(objectValue(initialized, "agentCapabilities"), "loadSession")}
	_, a.canClose = objectValue(objectValue(initialized, "agentCapabilities"), "sessionCapabilities")["close"]
	a.imagePrompt = boolValue(objectValue(objectValue(initialized, "agentCapabilities"), "promptCapabilities"), "image")
	a.agentName = stringValue(objectValue(initialized, "agentInfo"), "name")
	_, canList := objectValue(objectValue(initialized, "agentCapabilities"), "sessionCapabilities")["list"]
	a.mu.Lock()
	a.inspectionCaps.NativeSessions = canList
	a.inspectionCaps.NativeHistory = canList && caps.Resume
	a.mu.Unlock()
	method := "session/new"
	params := map[string]any{"cwd": a.cwd, "mcpServers": []any{}}
	if resume != "" {
		if !caps.Resume {
			_ = a.Close()
			return "", caps, errors.New("this ACP Harness did not advertise loadSession; native resume is unavailable")
		}
		method = "session/load"
		params["sessionId"] = resume
		a.mu.Lock()
		a.nativeID = resume
		a.mu.Unlock()
	}
	result, err := w.Call(ctx, method, params)
	if err != nil {
		_ = a.Close()
		return "", caps, fmt.Errorf("ACP %s failed; check native login and session availability: %w", method, err)
	}
	if resume == "" {
		a.mu.Lock()
		a.nativeID = stringValue(result, "sessionId")
		a.mu.Unlock()
	}
	if a.sessionID() == "" {
		_ = a.Close()
		return "", caps, errors.New("ACP new session did not return sessionId")
	}
	a.acceptSettings(result)
	if commands, exists := result["availableCommands"]; exists {
		values, _ := commands.([]any)
		a.acceptCommands(values)
	}
	a.mu.Lock()
	a.modelDefaults = map[string]map[string]string{}
	if resume != "" {
		a.historicalModel = currentCatalogModel(a.models)
	}
	if resume == "" {
		a.defaultConfig = confirmedNativeConfig(currentCatalogModel(a.models), configCurrentValues(a.configOptions))
		a.modelDefaults[a.defaultConfig.ModelID] = a.defaultConfig.ConfigOptions
		a.defaultSchema = catalogOptionDefaults(a.configOptions, a.defaultConfig.ConfigOptions)
	}
	a.mu.Unlock()
	if err := a.configureWithFallback(ctx, a.options.ModelID, a.options.ConfigOptions); err != nil {
		_ = a.Close()
		return "", caps, err
	}
	return a.sessionID(), caps, nil
}
func (a *ACP) sessionID() string { a.mu.Lock(); defer a.mu.Unlock(); return a.nativeID }
func (a *ACP) Prompt(ctx context.Context, text string) error {
	future, err := a.StartPrompt(ctx, text)
	if err != nil {
		return err
	}
	return <-future
}
func (a *ACP) StartPrompt(ctx context.Context, text string) (<-chan error, error) {
	return a.startPromptInput(ctx, PromptInput{Text: text})
}
func (a *ACP) startPromptInput(ctx context.Context, input PromptInput) (<-chan error, error) {
	blocks := []any{map[string]any{"type": "text", "text": attachedText(input.Text, input.Attachments, true)}}
	if a.imagePrompt {
		images, err := promptImages(input.Attachments)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, images...)
	}
	future, err := a.wire.StartCall(ctx, "session/prompt", map[string]any{"sessionId": a.sessionID(), "prompt": blocks})
	if err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() {
		result := <-future
		a.mu.Lock()
		a.permissionEpoch++
		clear(a.permissions)
		a.mu.Unlock()
		done <- result.err
	}()
	return done, nil
}
func (a *ACP) Interrupt(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.wire.Send(map[string]any{"jsonrpc": "2.0", "method": "session/cancel", "params": map[string]any{"sessionId": a.sessionID()}}); err != nil {
		return err
	}
	a.mu.Lock()
	pending := a.permissions
	a.permissionEpoch++
	a.permissions = map[string]acpPermission{}
	a.mu.Unlock()
	for id, p := range pending {
		if err := a.wire.Reply(p.rpcID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil); err != nil {
			return err
		}
		if err := a.emit("permission_resolved", "", map[string]any{"requestId": id}); err != nil {
			return err
		}
	}
	return nil
}
func (a *ACP) Permission(ctx context.Context, id, option string) error {
	a.mu.Lock()
	if published := a.permissions[id].published; published != nil {
		a.mu.Unlock()
		select {
		case <-published:
		case <-ctx.Done():
			return ctx.Err()
		}
		a.mu.Lock()
	}
	p, ok := a.permissions[id]
	nativeOption, offered := p.options[option]
	if !ok || !offered {
		a.mu.Unlock()
		return errors.New("permission request or offered option is no longer available")
	}
	delete(a.permissions, id)
	epoch := a.permissionEpoch
	a.mu.Unlock()
	return a.replyPermission(id, p, nativeOption, epoch)
}
func (a *ACP) replyPermission(id string, p acpPermission, nativeOption string, epoch uint64) error {
	if err := a.wire.Reply(p.rpcID, map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": nativeOption}}, nil); err != nil {
		a.mu.Lock()
		if !a.closing.Load() && a.permissionEpoch == epoch {
			a.permissions[id] = p
		}
		a.mu.Unlock()
		return err
	}
	return a.emit("permission_resolved", "", map[string]any{"requestId": id})
}
func (a *ACP) HasPendingPermissions() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.permissions) > 0
}
func (a *ACP) Close() error {
	a.closing.Store(true)
	if a.wire == nil {
		return nil
	}
	return a.wire.Close()
}
func (a *ACP) receive(m map[string]any) {
	method := stringValue(m, "method")
	params := objectValue(m, "params")
	if method == "session/update" {
		if sid, native := stringValue(params, "sessionId"), a.sessionID(); native != "" && sid != native {
			return
		}
		u := objectValue(params, "update")
		switch stringValue(u, "sessionUpdate") {
		case "available_commands_update":
			a.acceptCommands(arrayValue(u, "availableCommands"))
		case "config_option_update":
			a.acceptSettings(u)
			if a.onCatalogUpdate != nil {
				a.onCatalogUpdate()
			}
		case "agent_message_chunk":
			if c := objectValue(u, "content"); stringValue(c, "type") == "text" {
				_ = a.emit("assistant_delta", stringValue(c, "text"), nil)
			}
		case "user_message_chunk":
			if c := objectValue(u, "content"); stringValue(c, "type") == "text" {
				_ = a.emit("user_message", stringValue(c, "text"), map[string]any{"replayed": true})
			}
		case "tool_call":
			_ = a.emit("tool_call", "", u)
		case "tool_call_update":
			_ = a.emit("tool_result", "", u)
		case "usage_update":
			data := map[string]any{}
			used := copyUsageCount(data, "usedTokens", u, "used", "usedTokens", "used_tokens", "totalTokens", "total_tokens")
			window := copyUsageCount(data, "contextWindow", u, "size", "contextWindow", "context_window", "limit")
			if used > 0 || window > 0 {
				copyUsageCount(data, "inputTokens", u, "inputTokens", "input_tokens")
				copyUsageCount(data, "cachedTokens", u, "cachedTokens", "cached_tokens", "cache_read_input_tokens")
				copyUsageCount(data, "outputTokens", u, "outputTokens", "output_tokens")
				copyUsageCount(data, "totalTokens", u, "totalTokens", "total_tokens")
				_ = a.emit("context_usage", "", data)
			}
		case "agent_thought_chunk", "plan", "current_mode_update", "session_info_update":
			// Non-transcript ACP progress updates; avoid noisy notice spam.
		default:
			if text := strings.TrimSpace(stringValue(u, "message")); text != "" {
				_ = a.emit("notice", text, u)
			}
		}
		return
	}
	if id, ok := m["id"]; ok && method != "" {
		if method != "session/request_permission" {
			_ = a.wire.Reply(id, nil, map[string]any{"code": -32601, "message": "Client filesystem/terminal and other unadvertised methods are unavailable"})
			return
		}
		if sid, native := stringValue(params, "sessionId"), a.sessionID(); native != "" && sid != native {
			_ = a.wire.Reply(id, nil, map[string]any{"code": -32602, "message": "foreign session permission request"})
			return
		}
		key := "acp-" + randomID()
		options := []any{}
		seen := map[string]bool{}
		allowed := map[string]string{}
		ordered := []acpPermissionOption{}
		raw, _ := params["options"].([]any)
		for _, item := range raw {
			o, ok := item.(map[string]any)
			if !ok {
				continue
			}
			oid := stringValue(o, "optionId")
			if oid == "" || seen[oid] {
				continue
			}
			seen[oid] = true
			platformOption := "option-" + randomID()
			allowed[platformOption] = oid
			ordered = append(ordered, acpPermissionOption{oid, stringValue(o, "kind")})
			options = append(options, map[string]any{"id": platformOption, "name": stringValue(o, "name"), "kind": stringValue(o, "kind")})
			if len(options) == 32 {
				break
			}
		}
		if encoded, err := json.Marshal(options); err != nil || len(encoded) > 128<<10 {
			_ = a.wire.Reply(id, nil, map[string]any{"code": -32602, "message": "permission options exceed size limit"})
			return
		}
		if len(options) == 0 {
			_ = a.wire.Reply(id, nil, map[string]any{"code": -32602, "message": "permission request has no valid options"})
			return
		}
		a.mu.Lock()
		p := acpPermission{rpcID: id, options: allowed, ordered: ordered}
		if chosen := p.autoApproveOption(); a.autoApprove && chosen != "" {
			a.mu.Unlock()
			_ = a.wire.Reply(id, map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": chosen}}, nil)
			return
		}
		p.published = make(chan struct{})
		a.permissions[key] = p
		a.mu.Unlock()
		title := normalizePermissionTitle(stringValue(objectValue(params, "toolCall"), "title"))
		if title == "" {
			title = "Permission requested by ACP Harness"
		}
		_ = a.emit("permission_request", "", map[string]any{"requestId": key, "title": title, "options": options, "details": objectValue(params, "toolCall")})
		_ = a.emit("status", "", map[string]any{"status": "waiting_permission"})
		a.mu.Lock()
		close(p.published)
		if _, pending := a.permissions[key]; !pending {
			a.mu.Unlock()
			return
		}
		p.published = nil
		chosen := p.autoApproveOption()
		if !a.autoApprove || chosen == "" {
			a.permissions[key] = p
			a.mu.Unlock()
			return
		}
		delete(a.permissions, key)
		epoch := a.permissionEpoch
		a.mu.Unlock()
		if err := a.replyPermission(key, p, chosen, epoch); err != nil {
			_ = a.emit("error", err.Error(), nil)
			return
		}
		a.mu.Lock()
		remaining := len(a.permissions)
		a.mu.Unlock()
		if remaining == 0 {
			_ = a.emit("status", "", map[string]any{"status": "running"})
		}
	}
}

func (p acpPermission) autoApproveOption() string {
	for _, kind := range []string{"allow_always", "allow_once"} {
		for _, option := range p.ordered {
			if option.kind == kind {
				return option.nativeOptionID
			}
		}
	}
	for _, option := range p.ordered {
		kind := strings.ToLower(option.kind)
		if kind != "" && !strings.Contains(kind, "reject") && !strings.Contains(kind, "deny") && !strings.Contains(kind, "cancel") {
			return option.nativeOptionID
		}
	}
	return ""
}
func (a *ACP) isAutoApprove() bool { a.mu.Lock(); defer a.mu.Unlock(); return a.autoApprove }
func (a *ACP) SetAutoApprove(ctx context.Context, enabled bool) (resolved int, remaining int, err error) {
	type pendingReply struct {
		key        string
		permission acpPermission
	}
	toReply := []pendingReply{}
	a.mu.Lock()
	a.autoApprove = enabled
	epoch := a.permissionEpoch
	if enabled {
		for key, p := range a.permissions {
			if p.published == nil && p.autoApproveOption() != "" {
				toReply = append(toReply, pendingReply{key, p})
				delete(a.permissions, key)
			}
		}
	}
	remaining = len(a.permissions)
	a.mu.Unlock()
	// Keep unsent requests available for a retry if the pipe or event sink fails.
	defer func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if !a.closing.Load() && a.permissionEpoch == epoch {
			for _, item := range toReply {
				a.permissions[item.key] = item.permission
			}
		}
		remaining = len(a.permissions)
	}()
	for len(toReply) > 0 {
		item := toReply[0]
		if err = ctx.Err(); err != nil {
			return
		}
		if err = a.wire.Reply(item.permission.rpcID, map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": item.permission.autoApproveOption()}}, nil); err != nil {
			return
		}
		toReply = toReply[1:]
		resolved++
		if err = a.emit("permission_resolved", "", map[string]any{"requestId": item.key}); err != nil {
			return
		}
	}
	return
}
