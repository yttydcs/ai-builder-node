package platform

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"
	"sync"
)

var errModelUnavailable = errors.New("model unavailable")

func unavailableModel(message string) error {
	return &modelUnavailableError{message}
}

type modelUnavailableError struct{ message string }

func (e *modelUnavailableError) Error() string { return e.message }
func (e *modelUnavailableError) Unwrap() error { return errModelUnavailable }

type nativeRPCError struct {
	code    string
	message string
	cause   error
}

func (e *nativeRPCError) Error() string { return e.cause.Error() }
func (e *nativeRPCError) Unwrap() error { return e.cause }

func classifiedNativeError(value map[string]any, message string, cause error) error {
	code := stringValue(value, "code")
	if code == "" {
		code = stringValue(objectValue(value, "data"), "code")
	}
	if code == "" {
		code = stringValue(value, "errorCode")
	}
	if code == "" {
		code = stringValue(value, "codexErrorInfo")
	}
	return &nativeRPCError{code: code, message: message, cause: cause}
}

func nativeRejection(err error) (string, string) {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || classifyAccountFailure(err, "", false) != nil {
		return "", ""
	}
	var rpc *nativeRPCError
	if !errors.As(err, &rpc) {
		return "", ""
	}
	return strings.ToLower(rpc.code), strings.TrimSuffix(strings.ToLower(strings.TrimSpace(rpc.message)), ".")
}

var modelRejectionMessage = regexp.MustCompile(`^(?:the )?(?:requested |selected )?model(?: ["'][a-z0-9._:/-]+["'])? is not (?:supported|available)(?: for (?:this|your) account)?$`)
var codexModelRejectionMessage = regexp.MustCompile(`^the ["'][a-z0-9._:/-]+["'] model is not supported when using codex with a chatgpt account$`)

func modelUnavailable(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, errModelUnavailable) {
		return classifyAccountFailure(err, "", false) == nil
	}
	code, message := nativeRejection(err)
	switch code {
	case "model_not_found", "model_unavailable", "model_not_supported", "model_not_allowed", "unsupportedmodel":
		return true
	}
	return modelRejectionMessage.MatchString(message) || codexModelRejectionMessage.MatchString(message) ||
		message == "your account does not have access to the model"
}

func firstAvailableNativeModel(models []NativeModel, rejected string) (NativeModel, bool) {
	for _, model := range models {
		if model.ID != rejected && model.IsDefault && !model.Hidden {
			return model, true
		}
	}
	for _, model := range models {
		if model.ID != rejected && !model.Hidden {
			return model, true
		}
	}
	return NativeModel{}, false
}

type defaultModelRetry interface {
	retryDefaultInput(context.Context, PromptInput) (<-chan error, error)
}

type modelFallback struct {
	options   []string
	requested string
	actual    NativeConfigResult
}

type modelFallbackState struct {
	mu       sync.Mutex
	fallback *modelFallback
}

func (s *modelFallbackState) recordModelFallback(requested string, actual NativeConfigResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fallback = &modelFallback{requested: requested, actual: actual}
}

func (s *modelFallbackState) recordOptionsFallback(options []string, actual NativeConfigResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fallback = &modelFallback{options: options, actual: actual}
}

func compatibleModelOptions(options []NativeConfigOption, selected map[string]string, publicIDs ...string) (map[string]string, []string) {
	kept := cloneSelections(selected)
	var dropped []string
	for id, value := range selected {
		if id == "model" {
			continue
		}
		available, known := false, slices.Contains(publicIDs, id)
		for _, option := range options {
			if option.ID != id || option.Category == "model" {
				continue
			}
			known = true
			for _, choice := range option.Options {
				if choice.Value == value {
					available = true
					break
				}
			}
		}
		if known && !available {
			delete(kept, id)
			dropped = append(dropped, id)
		}
	}
	slices.Sort(dropped)
	return kept, dropped
}

type rejectedNativeOption struct {
	id    string
	cause error
}

func (e *rejectedNativeOption) Error() string { return e.cause.Error() }
func (e *rejectedNativeOption) Unwrap() error { return e.cause }

func nativeOptionUnavailable(err error) bool {
	code, message := nativeRejection(err)
	switch code {
	case "unsupported_reasoning_effort", "unsupported_config_option", "config_option_unavailable":
		return true
	}
	switch message {
	case "unsupported reasoning effort", "reasoning effort is not supported", "thinking level is not supported", "unsupported thinking level", "configuration option is not supported":
		return true
	}
	return false
}

func applyCompatibleNativeOptions(apply func(map[string]string) error, selected, defaults map[string]string, dropped []string) ([]string, error) {
	for {
		err := apply(selected)
		var rejected *rejectedNativeOption
		if !errors.As(err, &rejected) || rejected.id == "" || selected[rejected.id] == "" {
			return dropped, err
		}
		value := defaults[rejected.id]
		if value == "" || selected[rejected.id] == value {
			delete(selected, rejected.id)
		} else {
			selected[rejected.id] = value
		}
		if !slices.Contains(dropped, rejected.id) {
			dropped = append(dropped, rejected.id)
			slices.Sort(dropped)
		}
	}
}

func needsHistoricalEffortReset(dropped []string, applied map[string]string, effortID string) bool {
	return slices.Contains(dropped, effortID) && applied[effortID] == ""
}

func usableCurrentEffort(options []NativeConfigOption, id, rejected string) string {
	for _, option := range options {
		if option.ID != id || option.CurrentValue == "" || option.CurrentValue == rejected {
			continue
		}
		if slices.ContainsFunc(option.Options, func(value NativeConfigValue) bool { return value.Value == option.CurrentValue }) {
			return option.CurrentValue
		}
	}
	return ""
}

// Only used after native state confirms there is no usable active effort.
func availableEffortFallback(options []NativeConfigOption, id, rejected string) string {
	for _, option := range options {
		if option.ID != id {
			continue
		}
		if rejected != "off" && slices.ContainsFunc(option.Options, func(value NativeConfigValue) bool { return value.Value == "off" }) {
			return "off"
		}
		for _, value := range option.Options {
			if value.Value != rejected {
				return value.Value
			}
		}
	}
	return ""
}

func catalogOptionDefaults(options []NativeConfigOption, defaults map[string]string, historic ...bool) []NativeConfigOption {
	result := make([]NativeConfigOption, 0, len(options))
	for _, option := range options {
		if option.Category == "model" || option.ID == "model" {
			continue
		}
		if len(historic) > 0 && historic[0] {
			option.CurrentValue = ""
		}
		if value, ok := defaults[option.ID]; ok {
			for _, choice := range option.Options {
				if choice.Value == value {
					option.CurrentValue = value
					break
				}
			}
		}
		result = append(result, option)
	}
	return result
}

func (s *modelFallbackState) takeModelFallback() *modelFallback {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := s.fallback
	s.fallback = nil
	return result
}

func (r *Runtime) reportModelFallback(id string, session *ownedSession, result *NativeConfigResult) bool {
	adapter, ok := session.adapter.(interface{ takeModelFallback() *modelFallback })
	if !ok {
		return false
	}
	fallback := adapter.takeModelFallback()
	if fallback == nil {
		return false
	}
	if result != nil {
		*result = fallback.actual
	}
	var applied []string
	for id, value := range fallback.actual.ConfigOptions {
		applied = append(applied, id+" = "+value)
	}
	slices.Sort(applied)
	detail := "本次回执确认生效模型「" + fallback.actual.ModelID + "」。"
	if len(applied) > 0 {
		detail += " 已核对的生效设置为 " + strings.Join(applied, "、") + "。"
	}
	if len(fallback.options) > 0 {
		_ = r.emit(id, "notice", "当前模型不支持所选设置（"+strings.Join(fallback.options, "、")+"）。"+detail+" 正在重新读取模型目录。", map[string]any{
			"kind": "config_options_fallback", "modelId": fallback.actual.ModelID, "options": fallback.options,
		})
	} else {
		_ = r.emit(id, "notice", "当前账号不支持所选模型「"+fallback.requested+"」，已自动切换到可用模型。"+detail+" 正在重新读取模型目录。", map[string]any{
			"kind": "model_fallback", "requestedModelId": fallback.requested, "modelId": fallback.actual.ModelID,
		})
	}
	return true
}
