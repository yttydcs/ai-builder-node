package platform

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

func inspectPi(ctx context.Context, profile HarnessConfig, cwd string, request InspectionRequest) (result InspectionResult, err error) {
	result = emptyInspection(request.Kind)
	if request.Kind == "native_sessions" {
		result.Warnings = []string{"Pi RPC does not expose native session enumeration. Existing platform conversations remain available."}
		return result, nil
	}
	messages, budget := []NativeMessage{}, 48<<10
	var historyMu sync.Mutex
	adapter, err := NewPi(profile, cwd, func(kind, text string, _ map[string]any) error {
		historyMu.Lock()
		defer historyMu.Unlock()
		if (kind == "user_message" || kind == "assistant_message") && budget > 0 && len(messages) < 100 {
			role := "assistant"
			if kind == "user_message" {
				role = "user"
			}
			text = shortText(text, min(12000, budget))
			budget -= len(text)
			messages = append(messages, NativeMessage{Role: role, Text: text})
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	pi := adapter.(*Pi)
	defer func() { err = errors.Join(err, pi.Close()) }()
	if request.Kind == "native_session" {
		if _, _, err := pi.Open(ctx, request.NativeSessionID); err != nil {
			return result, errors.New("known Pi history could not be loaded through public RPC")
		}
		historyMu.Lock()
		result.NativeSession = &NativeSessionDetail{NativeSessionSummary: NativeSessionSummary{ID: request.NativeSessionID, Title: "Pi session", Cwd: cwd}, Messages: append([]NativeMessage(nil), messages...)}
		historyMu.Unlock()
		result.Capabilities.NativeHistory = true
		return result, nil
	}
	// The documented CLI suppresses persistent session creation for catalog reads.
	command := strings.TrimSuffix(strings.ToLower(filepath.Base(profile.Command)), ".cmd")
	command = strings.TrimSuffix(command, ".exe")
	if command == "pi" {
		profile.Args = append(append([]string(nil), profile.Args...), "--no-session")
	}
	ready := make(chan struct{})
	wire, err := StartWire(profile, cwd, func(message map[string]any) { <-ready; pi.onMessage(message) }, pi.onExit)
	if err != nil {
		return result, err
	}
	pi.mu.Lock()
	pi.wire = wire
	pi.mu.Unlock()
	close(ready)
	if state, stateErr := pi.call(ctx, "get_state", nil); stateErr == nil {
		pi.rememberPiDefault(state)
	}
	if request.ModelID != "" {
		if err := pi.selectModel(ctx, request.ModelID); err != nil {
			return result, err
		}
	}
	return pi.Catalog(ctx)
}

func (p *Pi) Configure(options SessionOptions) error {
	if err := validateModelID(options.ModelID); err != nil {
		return err
	}
	selected, err := decodeConfigOptions(options.ConfigOptions)
	if err != nil {
		return err
	}
	options.ConfigOptions = selected
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.wire != nil || p.closed {
		return errors.New("Pi options must be selected before opening")
	}
	p.options = options
	return nil
}

func (p *Pi) Catalog(ctx context.Context) (InspectionResult, error) {
	result := emptyInspection("catalog")
	options, modelID, configErr := p.nativeConfig(ctx)
	models, _, err := p.nativeModels(ctx)
	if err == nil {
		result.Models = models
		result.Capabilities.Models, result.Capabilities.ModelSelection = true, true
	} else {
		if !unsupportedRPC(err) {
			return result, err
		}
		result.Warnings = append(result.Warnings, "Pi did not advertise model choices.")
	}
	if configErr == nil {
		p.mu.Lock()
		defaultModel := p.defaultConfig.ModelID
		defaultSchema := p.defaultSchema
		defaults := p.modelDefaults[modelID]
		p.mu.Unlock()
		for _, model := range models {
			if model.ID == defaultModel {
				result.DefaultModelID = model.ID
				break
			}
		}
		result.ConfigOptions = catalogOptionDefaults(options, defaults, modelID == p.historicalModel)
		result.Catalog = &CatalogMetadata{ModelID: modelID}
		for i := range result.Models {
			if result.Models[i].ID == modelID {
				result.Models[i].IsDefault = true
				result.Models[i].ConfigOptions = result.ConfigOptions
				result.Models[i].ConfigOptionsLoaded = true
			} else if result.Models[i].ID == result.DefaultModelID && defaultSchema != nil {
				result.Models[i].ConfigOptions = defaultSchema
				result.Models[i].ConfigOptionsLoaded = true
			}
		}
	} else {
		result.Warnings = append(result.Warnings, "Pi did not expose model-specific thinking choices through public RPC.")
	}
	commands, err := p.call(ctx, "get_commands", nil)
	if err == nil {
		values, ok := commands["commands"].([]any)
		if !ok {
			return result, errors.New("Pi returned an invalid command catalog")
		}
		result.Capabilities.Commands = true
		for _, raw := range values {
			command, _ := raw.(map[string]any)
			name := stringValue(command, "name")
			if name == "" || len(name) > 256 || strings.ContainsAny(name, "\x00\r\n") {
				continue
			}
			kind := "command"
			if stringValue(command, "source") == "skill" {
				kind = "skill"
				result.Capabilities.Skills = true
			}
			result.Tokens = append(result.Tokens, InputToken{ID: tokenIdentity(kind, name, "pi"), Kind: kind, Prefix: "/", Name: name, Description: shortText(stringValue(command, "description"), 1200), InsertText: "/" + name})
			if len(result.Tokens) >= 100 {
				break
			}
		}
	} else {
		result.Warnings = append(result.Warnings, "Pi's discoverable command list is unavailable.")
	}
	result.Warnings = append(result.Warnings, "Pi RPC does not enumerate native sessions; only histories already owned by this Node can be reopened.")
	return result, nil
}

func (p *Pi) nativeModels(ctx context.Context) ([]NativeModel, map[string]map[string]any, error) {
	response, err := p.call(ctx, "get_available_models", nil)
	if err != nil {
		return nil, nil, err
	}
	values, ok := response["models"].([]any)
	if !ok {
		return nil, nil, errors.New("Pi returned an invalid model list")
	}
	models, native := []NativeModel{}, map[string]map[string]any{}
	for _, raw := range values {
		model, _ := raw.(map[string]any)
		provider, id := stringValue(model, "provider"), stringValue(model, "id")
		key := provider + "/" + id
		if provider == "" || id == "" || validateModelID(key) != nil || native[key] != nil {
			continue
		}
		name := nativeLabel(stringValue(model, "name"), 256)
		if name == "" {
			name = key
		}
		entry := NativeModel{ID: key, Name: shortText(name, 256)}
		models = append(models, entry)
		native[key] = map[string]any{"provider": provider, "modelId": id}
		if len(models) > 4096 {
			return nil, nil, errors.New("Pi model catalog exceeds the 4096-model inspection boundary; no partial catalog returned")
		}
	}
	return models, native, nil
}

func piModelThinkingLevels(model map[string]any, currentLevel string) []NativeConfigValue {
	if !boolValue(model, "reasoning") {
		return nil
	}
	levels := []string{"off", "minimal", "low", "medium", "high"}
	if _, hasMap := model["thinkingLevelMap"]; hasMap {
		tmap := objectValue(model, "thinkingLevelMap")
		levels = slices.DeleteFunc(levels, func(level string) bool {
			value, mapped := tmap[level]
			return mapped && (value == nil || value == "")
		})
		for _, level := range []string{"xhigh", "max"} {
			if stringValue(tmap, level) != "" {
				levels = append(levels, level)
			}
		}
		var extra []string
		for level := range tmap {
			if stringValue(tmap, level) != "" && validConfigIdentity(level) && !slices.Contains(levels, level) {
				extra = append(extra, level)
			}
		}
		slices.Sort(extra)
		levels = append(levels, extra...)
	} else if validConfigIdentity(currentLevel) && !slices.Contains(levels, currentLevel) {
		levels = append(levels, currentLevel)
	}
	var options []NativeConfigValue
	for _, level := range levels {
		options = append(options, NativeConfigValue{Value: level, Name: level})
	}
	return options
}

func piThinkingConfig(options []NativeConfigValue, current string) []NativeConfigOption {
	if len(options) == 0 {
		return nil
	}
	return []NativeConfigOption{{ID: "thinking_level", Name: "Thinking", Category: "thought_level", Type: "select", CurrentValue: current, Options: options}}
}

func (p *Pi) nativeConfig(ctx context.Context) ([]NativeConfigOption, string, error) {
	state, err := p.call(ctx, "get_state", nil)
	if err != nil {
		return nil, "", err
	}
	model := objectValue(state, "model")
	provider, id := stringValue(model, "provider"), stringValue(model, "id")
	modelID := provider + "/" + id
	if provider == "" || id == "" || validateModelID(modelID) != nil {
		return nil, "", errors.New("Pi did not identify the current model")
	}
	thinkingLevel := stringValue(state, "thinkingLevel")
	result, err := p.call(ctx, "get_available_thinking_levels", nil)
	if unsupportedRPC(err) {
		return piThinkingConfig(piModelThinkingLevels(model, thinkingLevel), thinkingLevel), modelID, nil
	}
	if err != nil {
		return nil, modelID, err
	}
	values, ok := result["levels"].([]any)
	if !ok || len(values) > 64 {
		return nil, modelID, errors.New("Pi returned an invalid thinking-level list")
	}
	options := []NativeConfigValue{}
	for _, raw := range values {
		value, ok := raw.(string)
		if !ok || !validConfigIdentity(value) {
			return nil, "", errors.New("Pi returned an invalid thinking-level identity")
		}
		options = append(options, NativeConfigValue{Value: value, Name: value})
	}
	return piThinkingConfig(options, thinkingLevel), modelID, nil
}

func (p *Pi) selectConfig(ctx context.Context, selected map[string]string) error {
	if len(selected) == 0 {
		return nil
	}
	options, modelID, err := p.nativeConfig(ctx)
	if err != nil {
		return err
	}
	if err = validateConfigSelection(options, selected); err != nil {
		return err
	}
	if _, err = p.call(ctx, "set_thinking_level", map[string]any{"level": selected["thinking_level"]}); err != nil {
		if nativeOptionUnavailable(err) {
			return &rejectedNativeOption{id: "thinking_level", cause: err}
		}
		return err
	}
	state, err := p.call(ctx, "get_state", nil)
	if err != nil {
		return err
	}
	model := objectValue(state, "model")
	if stringValue(state, "thinkingLevel") != selected["thinking_level"] || stringValue(model, "provider")+"/"+stringValue(model, "id") != modelID {
		return errors.New("Pi did not confirm the selected thinking level")
	}
	return nil
}

func (p *Pi) rememberPiDefault(state map[string]any) {
	model := objectValue(state, "model")
	provider, id := stringValue(model, "provider"), stringValue(model, "id")
	if provider == "" || id == "" {
		return
	}
	values := map[string]string{}
	if value := stringValue(state, "thinkingLevel"); validConfigIdentity(value) {
		values["thinking_level"] = value
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.defaultConfig = confirmedNativeConfig(provider+"/"+id, values)
	p.modelDefaults = map[string]map[string]string{p.defaultConfig.ModelID: values}
}

func (p *Pi) configureSession(ctx context.Context, modelID string, selected map[string]string) error {
	return p.applySessionConfig(ctx, modelID, selected, false)
}

func (p *Pi) configureWithFallback(ctx context.Context, modelID string, selected map[string]string) error {
	err := p.applySessionConfig(ctx, modelID, selected, true)
	if modelID == "" || !modelUnavailable(err) {
		return err
	}
	return p.applyDefaultModel(ctx, modelID)
}

func (p *Pi) applyDefaultModel(ctx context.Context, rejected string) error {
	models, _, err := p.nativeModels(ctx)
	if err != nil {
		return err
	}
	defaults := p.defaultConfig
	for i := range models {
		models[i].IsDefault = models[i].ID == defaults.ModelID
	}
	model, ok := firstAvailableNativeModel(models, rejected)
	if !ok {
		return unavailableModel("Pi advertised no alternative model")
	}
	var values map[string]string
	if model.ID == defaults.ModelID {
		values = defaults.ConfigOptions
	}
	if err := p.configureSession(ctx, model.ID, values); err != nil {
		return err
	}
	options, current, err := p.nativeConfig(ctx)
	if err != nil {
		return err
	}
	actual := confirmedNativeConfig(current, configCurrentValues(options))
	if actual.State != "confirmed" || actual.ModelID != model.ID {
		return errors.New("Pi did not confirm the fallback model")
	}
	p.recordModelFallback(rejected, actual)
	return nil
}

func (p *Pi) retryDefaultInput(ctx context.Context, input PromptInput) (<-chan error, error) {
	rejected := input.ModelID
	if rejected == "" {
		_, current, err := p.nativeConfig(ctx)
		if err != nil {
			return nil, err
		}
		rejected = current
	}
	if err := p.applyDefaultModel(ctx, rejected); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		p.takeModelFallback()
		return nil, err
	}
	future, err := p.startPromptInput(ctx, input)
	if err != nil {
		p.takeModelFallback()
	}
	return future, err
}

func (p *Pi) applySessionConfig(ctx context.Context, modelID string, selected map[string]string, tolerate bool) error {
	if len(selected) == 0 {
		err := p.selectModel(ctx, modelID)
		if err != nil && modelID != "" {
			return configurationFailure(err, NativeConfigResult{State: "unknown"})
		}
		return err
	}
	oldOptions, oldModel, err := p.nativeConfig(ctx)
	if err != nil {
		return configurationFailure(err, NativeConfigResult{State: "unknown"})
	}
	oldValues := configCurrentValues(oldOptions)
	if !tolerate && (modelID == "" || modelID == oldModel) {
		if err := validateConfigSelection(oldOptions, selected); err != nil {
			oldValues["model"] = oldModel
			return nativeConfigFailure(err, true, oldValues)
		}
	}
	requestedEffort := selected["thinking_level"]
	// Reapplying the active historical model can reset its current effort,
	// even when we only need to validate a proposed setting.
	if !tolerate || modelID != oldModel || oldModel != p.historicalModel {
		err = p.selectModel(ctx, modelID)
	}
	var dropped []string
	var defaults map[string]string
	if err == nil && tolerate {
		var options []NativeConfigOption
		var current string
		options, current, err = p.nativeConfig(ctx)
		if err == nil {
			p.mu.Lock()
			if p.modelDefaults == nil {
				p.modelDefaults = map[string]map[string]string{}
			}
			if _, known := p.modelDefaults[current]; !known && current != oldModel && current != p.historicalModel {
				p.modelDefaults[current] = configCurrentValues(options)
			}
			defaults = p.modelDefaults[current]
			p.mu.Unlock()
			selected, dropped = compatibleModelOptions(options, selected, "thinking_level")
			for _, id := range dropped {
				if value := defaults[id]; value != "" && validateConfigSelection(options, map[string]string{id: value}) == nil {
					selected[id] = value
				}
			}
		}
	}
	if err == nil {
		if tolerate {
			dropped, err = applyCompatibleNativeOptions(func(values map[string]string) error { return p.selectConfig(ctx, values) }, selected, defaults, dropped)
		} else {
			err = p.selectConfig(ctx, selected)
		}
	}
	recoverEffort := oldModel == p.historicalModel && (modelID == "" || modelID == oldModel) && needsHistoricalEffortReset(dropped, selected, "thinking_level")
	if err == nil && recoverEffort {
		err = p.recoverHistoricalEffort(ctx, oldModel, requestedEffort, selected)
	}
	if err == nil && len(dropped) > 0 {
		options, current, readErr := p.nativeConfig(ctx)
		if readErr != nil {
			err = readErr
		} else {
			values := configCurrentValues(options)
			if recoverEffort && usableCurrentEffort(options, "thinking_level", requestedEffort) == "" {
				delete(values, "thinking_level")
			}
			actual := confirmedNativeConfig(current, values)
			if actual.State != "confirmed" {
				err = errors.New("Pi did not confirm the model configuration")
			} else {
				p.recordOptionsFallback(dropped, actual)
			}
		}
	}
	if err == nil {
		return nil
	}
	restoreCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	restored := p.selectModel(restoreCtx, oldModel) == nil
	if restoreErr := p.selectConfig(restoreCtx, oldValues); restoreErr != nil {
		restored = false
	}
	current, currentModel, stateErr := p.nativeConfig(restoreCtx)
	if stateErr != nil {
		return nativeConfigFailure(err, false, map[string]string{"state": "unconfirmed"})
	}
	actual := configCurrentValues(current)
	actual["model"] = currentModel
	return nativeConfigFailure(err, restored, actual)
}

func (p *Pi) recoverHistoricalEffort(ctx context.Context, modelID, rejected string, selected map[string]string) error {
	options, current, err := p.nativeConfig(ctx)
	if err != nil {
		return err
	}
	if current != modelID {
		return errors.New("Pi changed the native model while applying its configuration")
	}
	if usableCurrentEffort(options, "thinking_level", rejected) != "" {
		return nil
	}
	if err := p.selectModel(ctx, modelID); err != nil {
		return err
	}
	options, current, err = p.nativeConfig(ctx)
	if err != nil {
		return err
	}
	if current != modelID {
		return errors.New("Pi did not confirm the model while resetting historical effort")
	}
	if usableCurrentEffort(options, "thinking_level", rejected) == "" {
		if replacement := availableEffortFallback(options, "thinking_level", rejected); replacement != "" {
			selected["thinking_level"] = replacement
		}
	}
	return p.selectConfig(ctx, selected)
}

func (p *Pi) selectModel(ctx context.Context, modelID string) error {
	if modelID == "" {
		return nil
	}
	if err := validateModelID(modelID); err != nil {
		return err
	}
	_, native, err := p.nativeModels(ctx)
	if err != nil {
		return err
	}
	params, ok := native[modelID]
	if !ok {
		if len(native) == 0 {
			return errors.New("Pi did not advertise model choices")
		}
		return unavailableModel("selected model was not advertised by Pi")
	}
	selected, err := p.call(ctx, "set_model", params)
	if err != nil {
		return err
	}
	if stringValue(selected, "provider") != stringValue(params, "provider") || stringValue(selected, "id") != stringValue(params, "modelId") {
		return errors.New("Pi did not confirm the selected model")
	}
	return nil
}

func (p *Pi) StartMessage(ctx context.Context, text, modelID string, skillIDs []string) (<-chan error, error) {
	return p.StartConfiguredMessage(ctx, text, modelID, skillIDs, nil)
}
func (p *Pi) StartConfiguredMessage(ctx context.Context, text, modelID string, skillIDs []string, selected map[string]string) (<-chan error, error) {
	return p.StartInput(ctx, PromptInput{Text: text, ModelID: modelID, SkillIDs: skillIDs, ConfigOptions: selected})
}
func (p *Pi) StartInput(ctx context.Context, input PromptInput) (<-chan error, error) {
	modelID, skillIDs, selected := input.ModelID, input.SkillIDs, input.ConfigOptions
	if len(skillIDs) != 0 {
		return nil, errors.New("Pi skills use native /skill:name text commands, not Codex skill references")
	}
	if err := p.configureWithFallback(ctx, modelID, selected); err != nil {
		return nil, err
	}
	future, err := p.startPromptInput(ctx, input)
	if modelID == "" && selected == nil {
		return future, err
	}
	current := func() NativeConfigResult {
		readCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		options, id, err := p.nativeConfig(readCtx)
		if err != nil {
			return NativeConfigResult{State: "unknown"}
		}
		return confirmedNativeConfig(id, configCurrentValues(options))
	}
	if err != nil {
		return nil, configurationFailure(err, current())
	}
	return configurationFuture(future, current), nil
}
