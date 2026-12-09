package platform

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

func startInspectionWire(ctx context.Context, profile HarnessConfig, cwd string, acp bool) (*Wire, map[string]any, error) {
	ready := make(chan struct{})
	var wire *Wire
	var err error
	wire, err = StartWire(profile, cwd, func(message map[string]any) {
		<-ready
		if id, ok := message["id"]; ok && stringValue(message, "method") != "" {
			_ = wire.Reply(id, nil, map[string]any{"code": -32601, "message": "Read-only inspection does not provide interactive client services"})
		}
	}, func(error) {})
	if err != nil {
		return nil, nil, err
	}
	close(ready)
	params := map[string]any{"clientInfo": map[string]any{"name": "ai_builder_inspector", "version": "2"}}
	if acp {
		params["protocolVersion"] = 1
		params["clientCapabilities"] = map[string]any{"fs": map[string]any{"readTextFile": false, "writeTextFile": false}, "terminal": false}
	}
	initialized, err := wire.Call(ctx, "initialize", params)
	if err != nil {
		return nil, nil, errors.Join(err, wire.Close())
	}
	if acp {
		if version, ok := initialized["protocolVersion"].(float64); !ok || version != 1 {
			return nil, nil, errors.Join(errors.New("ACP protocolVersion 1 was not negotiated"), wire.Close())
		}
	} else if err := wire.Send(map[string]any{"method": "initialized", "params": map[string]any{}}); err != nil {
		return nil, nil, errors.Join(err, wire.Close())
	}
	return wire, initialized, nil
}

func inspectCodex(ctx context.Context, profile HarnessConfig, cwd string, request InspectionRequest) (result InspectionResult, err error) {
	result = emptyInspection(request.Kind)
	wire, _, err := startInspectionWire(ctx, profile, cwd, false)
	if err != nil {
		return result, fmt.Errorf("Codex inspection could not initialize: %w", err)
	}
	defer func() { err = errors.Join(err, wire.Close()) }()
	switch request.Kind {
	case "catalog":
		result, err := codexCatalog(ctx, wire, cwd)
		attachModelOptions(&result, request.ModelID)
		return result, err
	case "native_sessions":
		page, err := readCodexThreadList(ctx, wire, cwd, request.Limit, request.Cursor)
		if err != nil {
			return result, err
		}
		result.Capabilities.NativeSessions, result.Capabilities.NativeHistory = true, true
		for _, value := range arrayValue(page, "data") {
			thread, _ := value.(map[string]any)
			summary, err := codexThreadSummary(thread, cwd, request.ProjectID != "")
			if err != nil {
				result.Warnings = appendOnce(result.Warnings, "Some native sessions could not be verified within this project directory and were omitted.")
				continue
			}
			result.NativeSessions = append(result.NativeSessions, summary)
			if len(result.NativeSessions) >= request.Limit {
				break
			}
		}
		result.NextCursor = shortText(stringValue(page, "nextCursor"), 4096)
	case "native_session":
		thread, err := readCodexThread(ctx, wire, request.NativeSessionID, cwd, request.ProjectID != "")
		if err != nil {
			return result, err
		}
		summary, _ := codexThreadSummary(thread, cwd, request.ProjectID != "")
		page, err := wire.Call(ctx, "thread/items/list", map[string]any{"threadId": request.NativeSessionID, "limit": min(request.Limit, 50), "cursor": nullable(request.Cursor), "sortDirection": "asc"})
		var items []any
		if err == nil {
			values, ok := page["data"].([]any)
			if !ok {
				return result, errors.New("Codex returned an invalid native history page")
			}
			for _, value := range values {
				if entry, ok := value.(map[string]any); ok {
					items = append(items, objectValue(entry, "item"))
				}
			}
			result.NextCursor = shortText(stringValue(page, "nextCursor"), 4096)
		} else if unsupportedRPC(err) && request.Cursor == "" {
			full, err := wire.Call(ctx, "thread/read", map[string]any{"threadId": request.NativeSessionID, "includeTurns": true})
			if err != nil {
				return result, errors.New("Codex native history cannot be read by this installed App Server")
			}
			fullThread := objectValue(full, "thread")
			if stringValue(fullThread, "id") != request.NativeSessionID {
				return result, errors.New("Codex returned a different native history identity")
			}
			if _, err = codexThreadSummary(fullThread, cwd, request.ProjectID != ""); err != nil {
				return result, err
			}
			for _, value := range arrayValue(fullThread, "turns") {
				turn, _ := value.(map[string]any)
				items = append(items, arrayValue(turn, "items")...)
			}
			result.Warnings = append(result.Warnings, "This App Server returns unpaginated history; only a bounded preview is shown.")
		} else {
			return result, errors.New("Codex native history page is unavailable")
		}
		messages, clipped := codexHistoryMessages(items)
		result.NativeSession = &NativeSessionDetail{NativeSessionSummary: summary, Messages: messages}
		result.Capabilities.NativeSessions, result.Capabilities.NativeHistory = true, true
		if clipped {
			result.Warnings = append(result.Warnings, "Long messages were shortened in this preview; native history is unchanged.")
		}
	}
	return result, nil
}

func codexCatalog(ctx context.Context, wire *Wire, cwd string) (InspectionResult, error) {
	result := emptyInspection("catalog")
	models, err := readCodexModels(ctx, wire)
	if err == nil {
		// The catalog's recommended default can differ from the cwd's effective configuration.
		modelID, defaultErr := codexEffectiveDefaultModel(ctx, wire, cwd, models)
		result.DefaultModelID = currentCatalogModel(models)
		for i := range models {
			models[i].IsDefault = defaultErr == nil && models[i].ID == modelID
		}
		result.Models = models
		result.Capabilities.Models, result.Capabilities.ModelSelection = true, true
		if defaultErr != nil {
			result.Warnings = append(result.Warnings, defaultErr.Error())
		}
	} else if unsupportedRPC(err) {
		result.Warnings = append(result.Warnings, "This Harness did not advertise model choices through model/list.")
	} else {
		return result, err
	}
	tokens, _, err := readCodexSkills(ctx, wire, cwd)
	if err == nil {
		result.Tokens = tokens
		result.Capabilities.Skills = true
	} else {
		result.Warnings = append(result.Warnings, "Native skill catalog is unavailable from this installed Harness.")
	}
	if _, err := readCodexThreadList(ctx, wire, cwd, 1, ""); err == nil {
		result.Capabilities.NativeSessions, result.Capabilities.NativeHistory = true, true
	} else {
		result.Warnings = append(result.Warnings, err.Error())
	}
	return result, nil
}

func codexEffectiveDefaultModel(ctx context.Context, wire *Wire, cwd string, models []NativeModel) (string, error) {
	response, err := wire.Call(ctx, "config/read", map[string]any{"cwd": cwd, "includeLayers": false})
	if err != nil {
		// Native config diagnostics may contain private values; expose the failed method, not its raw response.
		return "", errors.New("Native Codex default model is unknown because config/read failed; select a model explicitly or check the installed Codex and local configuration")
	}
	config, ok := response["config"].(map[string]any)
	if !ok {
		return "", errors.New("Native Codex default model is unknown because config/read returned an invalid configuration; select a model explicitly")
	}
	value := config["model"]
	if value == nil || value == "" {
		var defaultID string
		defaults := 0
		for _, model := range models {
			if model.IsDefault {
				defaultID = model.ID
				defaults++
			}
		}
		if defaults == 1 {
			return defaultID, nil
		}
		return "", errors.New("Native Codex config/read did not specify a default model; select a model explicitly")
	}
	modelID, ok := value.(string)
	if !ok || validateModelID(modelID) != nil {
		return "", errors.New("Native Codex default model is unknown because config/read returned an invalid model; select a model explicitly")
	}
	for _, model := range models {
		if model.ID == modelID {
			return modelID, nil
		}
	}
	return "", unavailableModel(fmt.Sprintf("Native Codex default model %q is not present in its model catalog; select an available model explicitly", modelID))
}

func readCodexThreadList(ctx context.Context, wire *Wire, cwd string, limit int, cursor string) (map[string]any, error) {
	// Default thread/list may scan and repair rollouts even for a cwd-scoped
	// query. Request only the Harness's indexed metadata for bounded inspection.
	page, err := wire.Call(ctx, "thread/list", map[string]any{"cwd": cwd, "limit": limit, "cursor": nullable(cursor), "sortKey": "updated_at", "useStateDbOnly": true})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, errors.New("Indexed Codex native session listing timed out; no rollout scan fallback was attempted")
		}
		return nil, errors.New("Indexed Codex native session listing is unavailable; this App Server must support thread/list with useStateDbOnly. Update Codex if necessary; no rollout scan fallback was attempted")
	}
	if _, ok := page["data"].([]any); !ok {
		return nil, errors.New("Codex returned an invalid indexed native session list")
	}
	return page, nil
}

const codexPermissionMode = "permission_mode"

func codexPermissionOption() NativeConfigOption {
	return NativeConfigOption{
		ID: codexPermissionMode, Name: "权限模式", Category: "mode", Type: "select", CurrentValue: "workspace_write",
		Options: []NativeConfigValue{
			{Value: "read_only", Name: "只读", Description: "只读沙箱，仅查看与分析代码，不修改文件"},
			{Value: "workspace_write", Name: "请求批准", Description: "工作区可写，编辑外部文件或敏感命令时请求批准"},
			{Value: "full_access", Name: "完全访问", Description: "完全访问权限，可不受限制访问文件与网络且无需审批"},
		},
	}
}

func readCodexModels(ctx context.Context, wire *Wire) ([]NativeModel, error) {
	models := []NativeModel{}
	seen := map[string]bool{}
	cursors := map[string]bool{}
	cursor := ""
	for {
		page, err := wire.Call(ctx, "model/list", map[string]any{"limit": 100, "includeHidden": true, "cursor": nullable(cursor)})
		if err != nil {
			return nil, err
		}
		values, ok := page["data"].([]any)
		if !ok {
			return nil, errors.New("invalid Codex model catalog")
		}
		for _, value := range values {
			model, _ := value.(map[string]any)
			id := stringValue(model, "model")
			if id == "" {
				id = stringValue(model, "id")
			}
			if id == "" || validateModelID(id) != nil || seen[id] {
				continue
			}
			name := nativeLabel(stringValue(model, "displayName"), 256)
			if name == "" {
				name = id
			}
			options := []NativeConfigValue{}
			for _, raw := range arrayValue(model, "supportedReasoningEfforts") {
				entry, _ := raw.(map[string]any)
				value := stringValue(entry, "reasoningEffort")
				if validConfigIdentity(value) {
					options = append(options, NativeConfigValue{Value: value, Name: value, Description: nativeDescription(stringValue(entry, "description"), 1200)})
				}
			}
			native := NativeModel{ID: id, Name: name, Description: nativeDescription(stringValue(model, "description"), 1200), IsDefault: boolValue(model, "isDefault"), Hidden: boolValue(model, "hidden")}
			if len(options) > 0 {
				native.ConfigOptions = []NativeConfigOption{{ID: "reasoning_effort", Name: "Reasoning", Category: "thought_level", Type: "select", CurrentValue: stringValue(model, "defaultReasoningEffort"), Options: options}}
			}
			native.ConfigOptions = append(native.ConfigOptions, codexPermissionOption())
			models = append(models, native)
			seen[id] = true
			if len(models) > 4096 {
				return nil, errors.New("native model catalog exceeds the 4096-model inspection boundary; no partial catalog returned")
			}
		}
		cursor = stringValue(page, "nextCursor")
		if cursor == "" {
			break
		}
		if len(cursor) > 4096 || cursors[cursor] || len(cursors) >= 256 {
			return nil, errors.New("native model catalog pagination did not complete; no partial catalog returned")
		}
		cursors[cursor] = true
	}
	return models, nil
}

func (c *Codex) selectedConfig(ctx context.Context, modelID string, selected map[string]string) (string, error) {
	_, choices, _, err := c.codexModelOptions(ctx, modelID, selected, false)
	return choices["reasoning_effort"], err
}

func (c *Codex) turnConfig(ctx context.Context, modelID string, selected map[string]string) (string, map[string]string, []string, error) {
	return c.codexModelOptions(ctx, modelID, selected, true)
}

func (c *Codex) codexModelOptions(ctx context.Context, modelID string, selected map[string]string, tolerate bool) (string, map[string]string, []string, error) {
	if mode, provided := selected[codexPermissionMode]; provided {
		if mode == "" {
			selected = cloneSelections(selected)
			delete(selected, codexPermissionMode)
		} else if _, ok := codexPermissionModes[mode]; !ok {
			return "", nil, nil, fmt.Errorf("invalid Codex permission_mode %q: choose read_only, workspace_write, or full_access", mode)
		}
	}
	if modelID == "" && len(selected) == 0 {
		return "", selected, nil, nil
	}
	models, err := readCodexModels(ctx, c.wire)
	if err != nil {
		return "", nil, nil, err
	}
	effectiveModel := modelID
	if effectiveModel == "" {
		c.mu.Lock()
		effectiveModel = c.options.ModelID
		c.mu.Unlock()
		if effectiveModel == "" {
			effectiveModel, err = codexEffectiveDefaultModel(ctx, c.wire, c.cwd, models)
			if err != nil {
				return "", nil, nil, err
			}
		}
	}
	for _, model := range models {
		if model.ID != effectiveModel {
			continue
		}
		options := selected
		var dropped []string
		if tolerate {
			options, dropped = compatibleModelOptions(model.ConfigOptions, selected, "reasoning_effort", codexPermissionMode)
		}
		if err := validateConfigSelection(model.ConfigOptions, options); err != nil {
			return "", nil, nil, err
		}
		defaults := configCurrentValues(model.ConfigOptions)
		for _, id := range dropped {
			if value := defaults[id]; value != "" {
				options[id] = value
			}
		}
		return effectiveModel, options, dropped, nil
	}
	if len(models) == 0 {
		return "", nil, nil, errors.New("Codex did not advertise model choices")
	}
	return "", nil, nil, unavailableModel("selected model is not present in the native model catalog")
}

func (c *Codex) fallbackConfig(ctx context.Context, rejected, permissionMode string) (NativeConfigResult, error) {
	models, err := readCodexModels(ctx, c.wire)
	if err != nil {
		return NativeConfigResult{}, err
	}
	model, ok := firstAvailableNativeModel(models, rejected)
	if !ok {
		return NativeConfigResult{}, unavailableModel("Codex advertised no alternative model")
	}
	return codexModelDefaults(model, permissionMode), nil
}

func (c *Codex) defaultConfig(ctx context.Context, reportedModel, permissionMode string) (NativeConfigResult, error) {
	models, err := readCodexModels(ctx, c.wire)
	if err != nil {
		return NativeConfigResult{}, err
	}
	if reportedModel == "" {
		reportedModel, err = codexEffectiveDefaultModel(ctx, c.wire, c.cwd, models)
		if err != nil {
			return NativeConfigResult{}, err
		}
	}
	for _, model := range models {
		if model.ID == reportedModel {
			return codexModelDefaults(model, permissionMode), nil
		}
	}
	return NativeConfigResult{}, errors.New("Codex did not confirm its native default model")
}

func codexModelDefaults(model NativeModel, permissionMode string) NativeConfigResult {
	values := configCurrentValues(model.ConfigOptions)
	// The catalog default only initializes the picker. Model fallback must preserve session permissions.
	delete(values, codexPermissionMode)
	if permissionMode != "" {
		values[codexPermissionMode] = permissionMode
	}
	return confirmedNativeConfig(model.ID, values)
}

func readCodexSkills(ctx context.Context, wire *Wire, cwd string) ([]InputToken, map[string]map[string]any, error) {
	page, err := wire.Call(ctx, "skills/list", map[string]any{"cwds": []string{cwd}, "forceReload": false})
	if err != nil {
		return nil, nil, err
	}
	values, ok := page["data"].([]any)
	if !ok {
		return nil, nil, errors.New("invalid Codex skill catalog")
	}
	tokens, inputs := []InputToken{}, map[string]map[string]any{}
	for _, value := range values {
		entry, _ := value.(map[string]any)
		if nativeCwd := stringValue(entry, "cwd"); nativeCwd != "" {
			if _, err := validateNativeDirectory(cwd, nativeCwd, true); err != nil {
				continue
			}
		}
		for _, value := range arrayValue(entry, "skills") {
			skill, _ := value.(map[string]any)
			name, path := stringValue(skill, "name"), stringValue(skill, "path")
			if name == "" || len(name) > 256 || path == "" || len(path) > 4096 || strings.ContainsAny(name+path, "\x00\r\n") {
				continue
			}
			if enabled, ok := skill["enabled"].(bool); ok && !enabled {
				continue
			}
			id := tokenIdentity("skill", name, path)
			if _, exists := inputs[id]; exists {
				continue
			}
			tokens = append(tokens, InputToken{ID: id, Kind: "skill", Prefix: "$", Name: name, Description: shortText(stringValue(skill, "description"), 1200), InsertText: "$" + name})
			inputs[id] = map[string]any{"type": "skill", "name": name, "path": path}
			if len(tokens) >= 100 {
				return tokens, inputs, nil
			}
		}
	}
	return tokens, inputs, nil
}

func codexInput(ctx context.Context, wire *Wire, cwd, text string, skillIDs []string) ([]any, error) {
	input := []any{map[string]any{"type": "text", "text": text}}
	if len(skillIDs) == 0 {
		return input, nil
	}
	_, offered, err := readCodexSkills(ctx, wire, cwd)
	if err != nil {
		return nil, errors.New("selected skills cannot be verified against the native catalog")
	}
	for _, id := range skillIDs {
		item, ok := offered[id]
		if !ok {
			return nil, errors.New("selected skill is no longer available in this project's native catalog")
		}
		input = append(input, item)
	}
	return input, nil
}

func readCodexThread(ctx context.Context, wire *Wire, id, scope string, exact bool) (map[string]any, error) {
	result, err := wire.Call(ctx, "thread/read", map[string]any{"threadId": id, "includeTurns": false})
	if err != nil {
		return nil, errors.New("native thread identity cannot be verified through the public Harness interface")
	}
	thread := objectValue(result, "thread")
	if stringValue(thread, "id") != id {
		return nil, errors.New("native thread metadata did not match the requested identity")
	}
	if _, err := validateNativeDirectory(scope, stringValue(thread, "cwd"), exact); err != nil {
		return nil, err
	}
	return thread, nil
}

func codexThreadSummary(thread map[string]any, scope string, exact bool) (NativeSessionSummary, error) {
	cwd, err := validateNativeDirectory(scope, stringValue(thread, "cwd"), exact)
	id := stringValue(thread, "id")
	if err != nil || id == "" || len(id) > 4096 {
		return NativeSessionSummary{}, errors.New("native session metadata is invalid or outside project scope")
	}
	title := stringValue(thread, "name")
	if title == "" {
		title = stringValue(thread, "preview")
	}
	if title == "" {
		title = id
	}
	updated := ""
	if seconds, ok := thread["updatedAt"].(float64); ok && seconds > 0 {
		updated = time.Unix(int64(seconds), 0).UTC().Format(time.RFC3339)
	}
	return NativeSessionSummary{ID: id, Title: shortText(title, 256), Cwd: cwd, UpdatedAt: updated}, nil
}

func codexHistoryMessages(items []any) ([]NativeMessage, bool) {
	messages, clipped, budget := []NativeMessage{}, false, 48<<10
	for _, value := range items {
		item, _ := value.(map[string]any)
		role, text := "", ""
		switch stringValue(item, "type") {
		case "userMessage":
			role = "user"
			for _, value := range arrayValue(item, "content") {
				part, _ := value.(map[string]any)
				if stringValue(part, "type") == "text" {
					text += stringValue(part, "text")
				}
			}
		case "agentMessage":
			role, text = "assistant", stringValue(item, "text")
		}
		if role == "" || text == "" {
			continue
		}
		if budget <= 0 || len(messages) >= 100 {
			clipped = true
			break
		}
		limit := min(12000, budget)
		if len(text) > limit {
			text = shortText(text, limit)
			clipped = true
		}
		budget -= len(text)
		messages = append(messages, NativeMessage{Role: role, Text: text})
	}
	return messages, clipped
}

func arrayValue(value map[string]any, key string) []any {
	result, _ := value[key].([]any)
	return result
}
func nullable(value string) any {
	if value == "" {
		return nil
	}
	return value
}
func appendOnce(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

func (c *Codex) Configure(options SessionOptions) error {
	if err := validateModelID(options.ModelID); err != nil {
		return err
	}
	selected, err := decodeConfigOptions(options.ConfigOptions)
	if err != nil {
		return err
	}
	options.ConfigOptions = selected
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.wire != nil || c.closed {
		return errors.New("Codex session options must be set before opening")
	}
	c.options = options
	c.autoApprove = options.AutoApprove
	c.hadAutoApprove = options.AutoApprove || options.ResetAutoApprove
	return nil
}

func (c *Codex) Catalog(ctx context.Context) (InspectionResult, error) {
	c.mu.Lock()
	wire, cwd, closed := c.wire, c.cwd, c.closed
	c.mu.Unlock()
	if wire == nil || closed {
		return InspectionResult{}, fmt.Errorf("Codex session is not open")
	}
	result, err := codexCatalog(ctx, wire, cwd)
	c.mu.Lock()
	modelID := c.options.ModelID
	c.mu.Unlock()
	attachModelOptions(&result, modelID)
	return result, err
}
