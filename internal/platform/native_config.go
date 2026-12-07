package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Values are native protocol identities, never a platform-wide effort enum.
type NativeConfigValue struct {
	Value       string `json:"value"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type NativeConfigOption struct {
	ID           string              `json:"id"`
	Name         string              `json:"name"`
	Category     string              `json:"category,omitempty"`
	Type         string              `json:"type"`
	CurrentValue string              `json:"currentValue"`
	Options      []NativeConfigValue `json:"options"`
}

type CatalogMetadata struct {
	Activity      string `json:"activity,omitempty"`
	ErrorCode     string `json:"errorCode,omitempty"`
	Revision      uint64 `json:"revision,omitempty"`
	State         string `json:"state"`
	ModelID       string `json:"modelId,omitempty"`
	FetchedAt     string `json:"fetchedAt,omitempty"`
	LastAttemptAt string `json:"lastAttemptAt,omitempty"`
	Error         string `json:"error,omitempty"`
}

type NativeConfigResult struct {
	State         string            `json:"state"`
	ModelID       string            `json:"modelId,omitempty"`
	ConfigOptions map[string]string `json:"configOptions,omitempty"`
}

type nativeConfigurationError struct {
	cause  error
	Result NativeConfigResult
}

func (e *nativeConfigurationError) Error() string { return e.cause.Error() }
func (e *nativeConfigurationError) Unwrap() error { return e.cause }

func confirmedNativeConfig(modelID string, values map[string]string) NativeConfigResult {
	if modelID == "" || validateModelID(modelID) != nil || len(values) > 32 {
		return NativeConfigResult{State: "unknown"}
	}
	for id, value := range values {
		if !validConfigIdentity(id) || !validConfigIdentity(value) {
			return NativeConfigResult{State: "unknown"}
		}
	}
	return NativeConfigResult{State: "confirmed", ModelID: modelID, ConfigOptions: cloneSelections(values)}
}

func configurationFailure(err error, result NativeConfigResult) error {
	if err == nil {
		return nil
	}
	var known *nativeConfigurationError
	if errors.As(err, &known) {
		return err
	}
	return &nativeConfigurationError{cause: err, Result: result}
}

func configurationFuture(future <-chan error, result func() NativeConfigResult) <-chan error {
	done := make(chan error, 1)
	go func() {
		err := <-future
		if err != nil {
			err = configurationFailure(err, result())
		}
		done <- err
	}()
	return done
}

func nativeConfigFailure(cause error, restored bool, current map[string]string) error {
	raw, _ := json.Marshal(current)
	status := "prior native settings restored"
	result := NativeConfigResult{State: "unknown"}
	if restored {
		values := cloneSelections(current)
		delete(values, "model")
		result = confirmedNativeConfig(current["model"], values)
		if result.State == "unknown" {
			restored = false
		}
	}
	if !restored {
		status = "native settings could not be confirmed; this owned session must be reopened"
	}
	return &nativeConfigurationError{cause: fmt.Errorf("%w; %s; current native choices: %s", cause, status, shortText(string(raw), 4096)), Result: result}
}

func configCurrentValues(options []NativeConfigOption) map[string]string {
	values := map[string]string{}
	for _, option := range options {
		if option.Category != "model" && option.ID != "model" && validConfigIdentity(option.CurrentValue) {
			values[option.ID] = option.CurrentValue
		}
	}
	return values
}

type configuredMessageAdapter interface {
	StartConfiguredMessage(context.Context, string, string, []string, map[string]string) (<-chan error, error)
}

func validConfigIdentity(s string) bool {
	if strings.TrimSpace(s) == "" || len(s) > 256 || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func nativeLabel(s string, limit int) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	return shortText(strings.TrimSpace(s), limit)
}

func nativeDescription(s string, limit int) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t' {
			return ' '
		}
		return r
	}, s)
	return shortText(s, limit)
}

func decodeConfigOptions(value any) (map[string]string, error) {
	if value == nil {
		return nil, nil
	}
	raw, err := json.Marshal(value)
	if err == nil && string(raw) == "null" {
		return nil, nil
	}
	var selected map[string]string
	if err != nil || json.Unmarshal(raw, &selected) != nil || selected == nil || len(selected) > 16 {
		return nil, errors.New("configOptions must be an object of at most 16 native select identities")
	}
	for id, value := range selected {
		if !validConfigIdentity(id) || !validConfigIdentity(value) {
			return nil, errors.New("configOptions contains an invalid native identity or value")
		}
	}
	return selected, nil
}

func nativeSelectOptions(values []any) ([]NativeConfigOption, error) {
	options := []NativeConfigOption{}
	identities := map[string]bool{}
	for _, raw := range values {
		entry, _ := raw.(map[string]any)
		id := stringValue(entry, "id")
		if stringValue(entry, "type") != "select" {
			continue
		}
		if !validConfigIdentity(id) || identities[id] {
			return nil, errors.New("native select metadata contains an invalid or duplicate option identity")
		}
		identities[id] = true
		current := stringValue(entry, "currentValue")
		if raw, exists := entry["currentValue"]; exists {
			if _, ok := raw.(string); !ok {
				return nil, errors.New("native current identity must be a string")
			}
		}
		if current != "" && !validConfigIdentity(current) {
			return nil, errors.New("native select metadata contains an invalid current identity")
		}
		option := NativeConfigOption{ID: id, Name: nativeLabel(stringValue(entry, "name"), 256), Category: nativeLabel(stringValue(entry, "category"), 128), Type: "select", CurrentValue: current, Options: []NativeConfigValue{}}
		if option.Name == "" {
			option.Name = id
		}
		seen := map[string]bool{}
		var choiceErr error
		appendChoice := func(raw any) {
			choice, _ := raw.(map[string]any)
			value := stringValue(choice, "value")
			if !validConfigIdentity(value) || seen[value] {
				choiceErr = errors.New("native select metadata contains an invalid or duplicate choice identity")
				return
			}
			name := stringValue(choice, "name")
			if name == "" {
				name = value
			}
			name = nativeLabel(name, 256)
			if name == "" {
				name = value
			}
			option.Options = append(option.Options, NativeConfigValue{Value: value, Name: name, Description: nativeDescription(stringValue(choice, "description"), 1200)})
			seen[value] = true
		}
		for _, raw := range arrayValue(entry, "options") {
			group, _ := raw.(map[string]any)
			if nested, ok := group["options"].([]any); ok {
				for _, choice := range nested {
					appendChoice(choice)
				}
			} else {
				appendChoice(raw)
			}
		}
		if choiceErr != nil {
			return nil, choiceErr
		}
		if current != "" && !seen[current] {
			return nil, errors.New("native current choice is not in its advertised option list")
		}
		if len(option.Options) > 4096 {
			return nil, errors.New("native select metadata exceeds its choice boundary")
		}
		if len(option.Options) > 0 {
			options = append(options, option)
		}
	}
	if len(options) > 32 {
		return nil, errors.New("native select metadata exceeds its option boundary")
	}
	return options, nil
}

func validateConfigSelection(options []NativeConfigOption, selected map[string]string) error {
	for id, value := range selected {
		known := false
		for _, option := range options {
			if option.ID != id {
				continue
			}
			if option.Category == "model" || option.ID == "model" {
				return errors.New("select the native model with modelId, not configOptions")
			}
			for _, choice := range option.Options {
				if choice.Value == value {
					known = true
				}
			}
		}
		if !known {
			return errors.New("selected configuration was not advertised for the current native model")
		}
	}
	return nil
}

func cloneSelections(selected map[string]string) map[string]string {
	if selected == nil {
		return nil
	}
	copy := make(map[string]string, len(selected))
	for k, v := range selected {
		copy[k] = v
	}
	return copy
}

func currentCatalogModel(models []NativeModel) string {
	for _, m := range models {
		if m.IsDefault {
			return m.ID
		}
	}
	return ""
}

func attachModelOptions(result *InspectionResult, modelID string) {
	if modelID == "" {
		modelID = currentCatalogModel(result.Models)
	}
	for _, model := range result.Models {
		if model.ID == modelID {
			result.ConfigOptions = model.ConfigOptions
			result.Catalog = &CatalogMetadata{ModelID: modelID}
			return
		}
	}
}
