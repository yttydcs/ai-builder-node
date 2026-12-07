package platform

import (
	"context"
	"errors"
	"sync"
	"time"
)

func inspectACP(ctx context.Context, profile HarnessConfig, cwd string, request InspectionRequest) (result InspectionResult, err error) {
	result = emptyInspection(request.Kind)
	if request.Kind == "catalog" {
		if !request.ForceRefresh {
			result.Catalog = &CatalogMetadata{State: "unloaded", ModelID: request.ModelID}
			result.Warnings = []string{"Refresh this Harness on the machine page to load its native model and configuration choices."}
			return result, nil
		}
		adapter, openErr := NewACP(profile, cwd, func(string, string, map[string]any) error { return nil })
		if openErr != nil {
			return result, openErr
		}
		acp := adapter.(*ACP)
		defer func() {
			if acp.canClose && acp.sessionID() != "" {
				closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_, closeErr := acp.wire.Call(closeCtx, "session/close", map[string]any{"sessionId": acp.sessionID()})
				cancel()
				if closeErr != nil {
					err = errors.Join(err, errors.New("ACP catalog session cleanup could not be confirmed"))
				}
			}
			err = errors.Join(err, acp.Close())
		}()
		if _, _, openErr = acp.Open(ctx, ""); openErr != nil {
			return result, openErr
		}
		if request.ModelID != "" {
			if openErr = acp.selectModel(ctx, request.ModelID); openErr != nil {
				return result, openErr
			}
		}
		result, err = acp.Catalog(ctx)
		result.HarnessKey = canonicalHarnessKey(profile, acp.agentName)
		if !acp.canClose {
			result.Warnings = append(result.Warnings, "This ACP Harness has no public session/close method; the owned catalog process was stopped. Its native empty-session history may remain.")
		}
		return result, err
	}
	wire, initialized, err := startInspectionWire(ctx, profile, cwd, true)
	if err != nil {
		return result, errors.New("ACP inspection could not negotiate the public protocol")
	}
	defer func() { err = errors.Join(err, wire.Close()) }()
	caps := objectValue(initialized, "agentCapabilities")
	_, canList := objectValue(caps, "sessionCapabilities")["list"]
	result.Capabilities.NativeSessions = canList
	result.Capabilities.NativeHistory = canList && boolValue(caps, "loadSession")
	if !canList {
		return result, errors.New("this ACP Harness does not advertise native session listing")
	}
	params := map[string]any{"cwd": cwd}
	if request.Cursor != "" {
		params["cursor"] = request.Cursor
	}
	page, err := wire.Call(ctx, "session/list", params)
	if err != nil {
		return result, errors.New("ACP native session list is unavailable")
	}
	values, ok := page["sessions"].([]any)
	if !ok {
		return result, errors.New("ACP returned an invalid native session list")
	}
	for _, value := range values {
		entry, _ := value.(map[string]any)
		nativeCwd, scopeErr := validateNativeDirectory(cwd, stringValue(entry, "cwd"), request.ProjectID != "")
		id := stringValue(entry, "sessionId")
		if scopeErr != nil || id == "" || len(id) > 4096 {
			result.Warnings = appendOnce(result.Warnings, "Native sessions outside the verified project directory were omitted.")
			continue
		}
		title := stringValue(entry, "title")
		if title == "" {
			title = id
		}
		result.NativeSessions = append(result.NativeSessions, NativeSessionSummary{ID: id, Title: shortText(title, 256), Cwd: nativeCwd, UpdatedAt: shortText(stringValue(entry, "updatedAt"), 64)})
		if len(result.NativeSessions) >= request.Limit {
			break
		}
	}
	result.NextCursor = shortText(stringValue(page, "nextCursor"), 4096)
	if request.Kind == "native_sessions" {
		return result, nil
	}
	if !result.Capabilities.NativeHistory {
		return result, errors.New("this ACP Harness does not advertise public history loading")
	}
	var summary NativeSessionSummary
	for _, candidate := range result.NativeSessions {
		if candidate.ID == request.NativeSessionID {
			summary = candidate
			break
		}
	}
	if summary.ID == "" {
		summary, err = verifiedACPSession(ctx, profile, cwd, request.NativeSessionID, request.ProjectID != "")
		if err != nil {
			return result, err
		}
	}
	if err := wire.Close(); err != nil {
		return result, err
	}
	var mu sync.Mutex
	messages := []NativeMessage{}
	budget := 48 << 10
	adapter, err := NewACP(profile, cwd, func(kind, text string, _ map[string]any) error {
		if kind == "user_message" || kind == "assistant_delta" || kind == "assistant_message" {
			role := "assistant"
			if kind == "user_message" {
				role = "user"
			}
			mu.Lock()
			defer mu.Unlock()
			if len(messages) < 100 && budget > 0 {
				text = shortText(text, min(12000, budget))
				budget -= len(text)
				messages = append(messages, NativeMessage{Role: role, Text: text})
			}
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, adapter.Close()) }()
	if _, _, err := adapter.Open(ctx, request.NativeSessionID); err != nil {
		return result, errors.New("ACP native history could not be loaded")
	}
	mu.Lock()
	result.NativeSession = &NativeSessionDetail{NativeSessionSummary: summary, Messages: append([]NativeMessage(nil), messages...)}
	mu.Unlock()
	result.NativeSessions = []NativeSessionSummary{}
	result.NextCursor = ""
	return result, nil
}

func verifiedACPSession(ctx context.Context, profile HarnessConfig, cwd, nativeID string, exact bool) (NativeSessionSummary, error) {
	request := InspectionRequest{Kind: "native_sessions", NativeSessionID: nativeID, Limit: 100}
	if exact {
		request.ProjectID = "scope"
	}
	for page := 0; page < 4; page++ {
		result, err := inspectACP(ctx, profile, cwd, request)
		if err != nil {
			return NativeSessionSummary{}, err
		}
		for _, session := range result.NativeSessions {
			if session.ID == nativeID {
				return session, nil
			}
		}
		if result.NextCursor == "" || result.NextCursor == request.Cursor {
			break
		}
		request.Cursor = result.NextCursor
	}
	return NativeSessionSummary{}, errors.New("native session ownership could not be verified through this ACP Harness")
}

func (a *ACP) Configure(options SessionOptions) error {
	if err := validateModelID(options.ModelID); err != nil {
		return err
	}
	selected, err := decodeConfigOptions(options.ConfigOptions)
	if err != nil {
		return err
	}
	options.ConfigOptions = selected
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.wire != nil || a.closing.Load() {
		return errors.New("ACP options must be selected before opening")
	}
	a.options = options
	a.autoApprove = options.AutoApprove
	return nil
}

func (a *ACP) Catalog(context.Context) (InspectionResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	result := emptyInspection("catalog")
	if a.configErr != nil {
		return result, a.configErr
	}
	result.Models = append(result.Models, a.models...)
	result.Tokens = append(result.Tokens, a.tokens...)
	result.Capabilities = a.inspectionCaps
	result.ConfigOptions = append([]NativeConfigOption(nil), a.configOptions...)
	modelID := currentCatalogModel(a.models)
	for _, model := range result.Models {
		if model.ID == a.defaultConfig.ModelID {
			result.DefaultModelID = model.ID
			break
		}
	}
	result.Catalog = &CatalogMetadata{ModelID: modelID}
	for i := range result.Models {
		if result.Models[i].ID == modelID {
			result.Models[i].ConfigOptions = catalogOptionDefaults(a.configOptions, a.modelDefaults[modelID], modelID == a.historicalModel)
			result.Models[i].ConfigOptionsLoaded = true
		} else if result.Models[i].ID == result.DefaultModelID && a.defaultSchema != nil {
			result.Models[i].ConfigOptions = a.defaultSchema
			result.Models[i].ConfigOptionsLoaded = true
		}
	}
	result.HarnessKey = canonicalHarnessKey(a.profile, a.agentName)
	if !result.Capabilities.Models {
		result.Warnings = append(result.Warnings, "This ACP session did not advertise model choices; native defaults remain in effect.")
	} else if !result.Capabilities.ModelSelection {
		result.Warnings = append(result.Warnings, "This ACP Harness publishes legacy model metadata but did not advertise configOptions model selection; native defaults remain in effect.")
	}
	return result, nil
}

func (a *ACP) acceptSettings(value map[string]any) {
	models := []NativeModel{}
	modelConfigID := ""
	options, parseErr := nativeSelectOptions(arrayValue(value, "configOptions"))
	if parseErr != nil {
		a.mu.Lock()
		a.configErr = parseErr
		a.mu.Unlock()
		return
	}
	for _, option := range options {
		if option.Category != "model" && option.ID != "model" {
			continue
		}
		modelConfigID = option.ID
		for _, choice := range option.Options {
			models = append(models, NativeModel{ID: choice.Value, Name: choice.Name, Description: choice.Description, IsDefault: choice.Value == option.CurrentValue})
		}
	}
	if modelConfigID == "" {
		legacy := objectValue(value, "models")
		seen := map[string]bool{}
		for _, raw := range arrayValue(legacy, "availableModels") {
			entry, _ := raw.(map[string]any)
			id := stringValue(entry, "modelId")
			if id == "" || validateModelID(id) != nil || seen[id] {
				continue
			}
			seen[id] = true
			name := nativeLabel(stringValue(entry, "name"), 256)
			if name == "" {
				name = id
			}
			models = append(models, NativeModel{ID: id, Name: name, Description: nativeDescription(stringValue(entry, "description"), 1200), IsDefault: id == stringValue(legacy, "currentModelId")})
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	_, hasConfig := value["configOptions"]
	_, hasModels := value["models"]
	if hasConfig || hasModels {
		if hasConfig {
			a.configRevision++
		}
		a.configErr = nil
		a.configOptions = options
		a.models = models
		a.modelConfigID = modelConfigID
		a.inspectionCaps.Models = len(models) > 0
		a.inspectionCaps.ModelSelection = modelConfigID != "" && len(models) > 0
	}
}

func (a *ACP) applyConfigValues(ctx context.Context, selected map[string]string) error {
	if len(selected) == 0 {
		return nil
	}
	a.mu.Lock()
	options := append([]NativeConfigOption(nil), a.configOptions...)
	id := a.nativeID
	configErr := a.configErr
	a.mu.Unlock()
	if configErr != nil {
		return configErr
	}
	if err := validateConfigSelection(options, selected); err != nil {
		return err
	}
	// Revalidate after each native change: a model/mode may change the choices
	// offered by subsequent settings, and accepting the old list would be unsafe.
	for _, option := range options {
		value, ok := selected[option.ID]
		if !ok {
			continue
		}
		a.mu.Lock()
		current := append([]NativeConfigOption(nil), a.configOptions...)
		a.mu.Unlock()
		if err := validateConfigSelection(current, map[string]string{option.ID: value}); err != nil {
			return err
		}
		response, err := a.wire.Call(ctx, "session/set_config_option", map[string]any{"sessionId": id, "configId": option.ID, "value": value})
		if err != nil {
			if nativeOptionUnavailable(err) {
				return &rejectedNativeOption{id: option.ID, cause: err}
			}
			return err
		}
		a.acceptSettings(response)
		a.mu.Lock()
		if a.configErr != nil {
			configErr := a.configErr
			a.mu.Unlock()
			return configErr
		}
		confirmed := false
		for _, updated := range a.configOptions {
			if updated.ID == option.ID && updated.CurrentValue == value {
				confirmed = true
			}
		}
		a.mu.Unlock()
		if !confirmed {
			return errors.New("ACP did not confirm the selected native configuration")
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for id, value := range selected {
		confirmed := false
		for _, option := range a.configOptions {
			if option.ID == id && option.CurrentValue == value {
				confirmed = true
			}
		}
		if !confirmed {
			return errors.New("ACP changed a selected configuration while applying another option")
		}
	}
	return nil
}

func (a *ACP) configureSession(ctx context.Context, modelID string, selected map[string]string) error {
	return a.applySessionConfig(ctx, modelID, selected, false)
}

func (a *ACP) configureWithFallback(ctx context.Context, modelID string, selected map[string]string) error {
	err := a.applySessionConfig(ctx, modelID, selected, true)
	if modelID == "" || !modelUnavailable(err) {
		return err
	}
	return a.applyDefaultModel(ctx, modelID)
}

func (a *ACP) applyDefaultModel(ctx context.Context, rejected string) error {
	a.mu.Lock()
	models := append([]NativeModel(nil), a.models...)
	defaults := a.defaultConfig
	before := a.configRevision
	for i := range models {
		models[i].IsDefault = models[i].ID == defaults.ModelID
	}
	a.mu.Unlock()
	model, ok := firstAvailableNativeModel(models, rejected)
	if !ok {
		return unavailableModel("ACP advertised no alternative model")
	}
	var options map[string]string
	if model.ID == defaults.ModelID {
		options = defaults.ConfigOptions
	}
	if err := a.configureSession(ctx, model.ID, options); err != nil {
		return err
	}
	a.mu.Lock()
	actual := a.confirmFallbackSettings(before)
	a.mu.Unlock()
	if actual.State != "confirmed" || actual.ModelID != model.ID {
		return errors.New("ACP did not confirm the fallback model")
	}
	a.recordModelFallback(rejected, actual)
	return nil
}

func (a *ACP) retryDefaultInput(ctx context.Context, input PromptInput) (<-chan error, error) {
	rejected := input.ModelID
	if rejected == "" {
		a.mu.Lock()
		rejected = currentCatalogModel(a.models)
		a.mu.Unlock()
	}
	if rejected == "" {
		return nil, errors.New("ACP did not identify the rejected model")
	}
	if err := a.applyDefaultModel(ctx, rejected); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		a.takeModelFallback()
		return nil, err
	}
	future, err := a.startPromptInput(ctx, input)
	if err != nil {
		a.takeModelFallback()
	}
	return future, err
}

// ACP can confirm a resumed option only from fresh configuration metadata.
// Without a read RPC, a model-only receipt is the supported partial result.
func (a *ACP) confirmFallbackSettings(before uint64) NativeConfigResult {
	model := currentCatalogModel(a.models)
	if a.configRevision == before && model == a.historicalModel {
		return confirmedNativeConfig(model, nil)
	}
	return confirmedNativeConfig(model, configCurrentValues(a.configOptions))
}

func (a *ACP) applySessionConfig(ctx context.Context, modelID string, selected map[string]string, tolerate bool) error {
	if modelID == "" && len(selected) == 0 {
		return nil
	}
	a.mu.Lock()
	oldModel := currentCatalogModel(a.models)
	before := a.configRevision
	oldValues := configCurrentValues(a.configOptions)
	oldOptions := append([]NativeConfigOption(nil), a.configOptions...)
	configErr := a.configErr
	a.mu.Unlock()
	if configErr != nil {
		return configurationFailure(configErr, NativeConfigResult{State: "unknown"})
	}
	if !tolerate && (modelID == "" || modelID == oldModel) {
		if err := validateConfigSelection(oldOptions, selected); err != nil {
			oldValues["model"] = oldModel
			return nativeConfigFailure(err, true, oldValues)
		}
	}
	requestedEffort := selected["thought_level"]
	err := a.selectModel(ctx, modelID)
	var dropped []string
	var defaults map[string]string
	if err == nil && tolerate {
		a.mu.Lock()
		current := currentCatalogModel(a.models)
		if a.modelDefaults == nil {
			a.modelDefaults = map[string]map[string]string{}
		}
		if _, known := a.modelDefaults[current]; !known && current != oldModel && current != a.historicalModel {
			a.modelDefaults[current] = configCurrentValues(a.configOptions)
		}
		defaults = a.modelDefaults[current]
		selected, dropped = compatibleModelOptions(a.configOptions, selected, "thought_level")
		for _, id := range dropped {
			if value := a.modelDefaults[current][id]; value != "" {
				reset := map[string]string{id: value}
				if validateConfigSelection(a.configOptions, reset) == nil {
					selected[id] = value
				}
			}
		}
		a.mu.Unlock()
	}
	if err == nil {
		if tolerate {
			dropped, err = applyCompatibleNativeOptions(func(values map[string]string) error { return a.applyConfigValues(ctx, values) }, selected, defaults, dropped)
		} else {
			err = a.applyConfigValues(ctx, selected)
		}
	}
	recoverEffort := oldModel == a.historicalModel && (modelID == "" || modelID == oldModel) && needsHistoricalEffortReset(dropped, selected, "thought_level")
	if err == nil && recoverEffort {
		err = a.recoverHistoricalEffort(ctx, requestedEffort, selected)
	}
	if err == nil {
		expected := modelID
		if expected == "" {
			expected = oldModel
		}
		a.mu.Lock()
		actual := currentCatalogModel(a.models)
		a.mu.Unlock()
		if expected != "" && actual != expected {
			err = errors.New("ACP changed the native model while applying its configuration")
		}
	}
	if err == nil {
		if len(dropped) > 0 {
			a.mu.Lock()
			actual := a.confirmFallbackSettings(before)
			if recoverEffort {
				// session/load and subsequent config updates report the active
				// selection even when there is no separate default for it.
				if active := usableCurrentEffort(a.configOptions, "thought_level", requestedEffort); active != "" {
					if actual.ConfigOptions == nil {
						actual.ConfigOptions = map[string]string{}
					}
					actual.ConfigOptions["thought_level"] = active
				} else {
					delete(actual.ConfigOptions, "thought_level")
				}
			}
			a.mu.Unlock()
			if actual.State != "confirmed" {
				return configurationFailure(errors.New("ACP did not confirm the model configuration"), actual)
			}
			a.recordOptionsFallback(dropped, actual)
		}
		return nil
	}
	restoreCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	restored := oldModel != ""
	if oldModel != "" {
		if restoreErr := a.selectModel(restoreCtx, oldModel); restoreErr != nil {
			restored = false
		}
	}
	if restoreErr := a.applyConfigValues(restoreCtx, oldValues); restoreErr != nil {
		restored = false
	}
	a.mu.Lock()
	current := configCurrentValues(a.configOptions)
	current["model"] = currentCatalogModel(a.models)
	a.mu.Unlock()
	return nativeConfigFailure(err, restored, current)
}

func (a *ACP) acceptCommands(values []any) {
	tokens := []InputToken{}
	for _, raw := range values {
		entry, _ := raw.(map[string]any)
		name := stringValue(entry, "name")
		if name == "" || len(name) > 256 {
			continue
		}
		tokens = append(tokens, InputToken{ID: tokenIdentity("command", name, "acp"), Kind: "command", Prefix: "/", Name: name, Description: shortText(stringValue(entry, "description"), 1200), InsertText: "/" + name})
		if len(tokens) >= 100 {
			break
		}
	}
	a.mu.Lock()
	a.tokens = tokens
	a.inspectionCaps.Commands = true
	a.mu.Unlock()
}

func (a *ACP) recoverHistoricalEffort(ctx context.Context, rejected string, selected map[string]string) error {
	a.mu.Lock()
	modelID := currentCatalogModel(a.models)
	canReselect := a.modelConfigID != ""
	active := usableCurrentEffort(a.configOptions, "thought_level", rejected)
	a.mu.Unlock()
	if active != "" {
		return nil
	}
	if canReselect {
		if err := a.setModel(ctx, modelID, true); err != nil {
			return err
		}
	}
	a.mu.Lock()
	if usableCurrentEffort(a.configOptions, "thought_level", rejected) == "" {
		if replacement := availableEffortFallback(a.configOptions, "thought_level", rejected); replacement != "" {
			selected["thought_level"] = replacement
		}
	}
	a.mu.Unlock()
	return a.applyConfigValues(ctx, selected)
}

func (a *ACP) selectModel(ctx context.Context, modelID string) error {
	return a.setModel(ctx, modelID, false)
}

func (a *ACP) setModel(ctx context.Context, modelID string, reselect bool) error {
	if modelID == "" {
		return nil
	}
	if err := validateModelID(modelID); err != nil {
		return err
	}
	a.mu.Lock()
	id, configID, models := a.nativeID, a.modelConfigID, append([]NativeModel(nil), a.models...)
	configErr := a.configErr
	a.mu.Unlock()
	if configErr != nil {
		return configErr
	}
	known := false
	for _, model := range models {
		if model.ID == modelID {
			if model.IsDefault && !reselect {
				return nil
			}
			known = true
		}
	}
	if !known && len(models) > 0 {
		return unavailableModel("selected model was not advertised by this ACP session")
	}
	if configID == "" {
		return errors.New("ACP does not support public model selection in this session")
	}
	response, err := a.wire.Call(ctx, "session/set_config_option", map[string]any{"sessionId": id, "configId": configID, "value": modelID})
	if err != nil {
		return err
	}
	a.acceptSettings(response)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.configErr != nil {
		return a.configErr
	}
	for _, model := range a.models {
		if model.ID == modelID && model.IsDefault {
			return nil
		}
	}
	return errors.New("ACP did not confirm the selected model in its configuration response")
}

func (a *ACP) StartMessage(ctx context.Context, text, modelID string, skillIDs []string) (<-chan error, error) {
	return a.StartConfiguredMessage(ctx, text, modelID, skillIDs, nil)
}
func (a *ACP) StartConfiguredMessage(ctx context.Context, text, modelID string, skillIDs []string, selected map[string]string) (<-chan error, error) {
	return a.StartInput(ctx, PromptInput{Text: text, ModelID: modelID, SkillIDs: skillIDs, ConfigOptions: selected})
}
func (a *ACP) StartInput(ctx context.Context, input PromptInput) (<-chan error, error) {
	modelID, skillIDs, selected := input.ModelID, input.SkillIDs, input.ConfigOptions
	if len(skillIDs) != 0 {
		return nil, errors.New("ACP does not advertise structured skill references; use its native command syntax")
	}
	if err := a.configureWithFallback(ctx, modelID, selected); err != nil {
		return nil, err
	}
	future, err := a.startPromptInput(ctx, input)
	if modelID == "" && selected == nil {
		return future, err
	}
	current := func() NativeConfigResult {
		a.mu.Lock()
		defer a.mu.Unlock()
		return confirmedNativeConfig(currentCatalogModel(a.models), configCurrentValues(a.configOptions))
	}
	if err != nil {
		return nil, configurationFailure(err, current())
	}
	return configurationFuture(future, current), nil
}
