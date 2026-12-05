package platform

import "context"

type Capabilities struct {
	Prompt      bool `json:"prompt"`
	Interrupt   bool `json:"interrupt"`
	Permissions bool `json:"permissions"`
	Resume      bool `json:"resume"`
	Steer       bool `json:"steer"`
	Inspect     bool `json:"inspect,omitempty"`
}

type HarnessConfig struct {
	runtimeEnv            map[string]string
	accountEnv            func() (map[string]string, error)
	ID                    string   `json:"id"`
	Name                  string   `json:"name"`
	Protocol              string   `json:"protocol"`
	Command               string   `json:"command"`
	Args                  []string `json:"args"`
	StartupTimeoutSeconds int      `json:"startupTimeoutSeconds,omitempty"`
}

type Harness struct {
	ID           string       `json:"id"`
	Name         string       `json:"name"`
	Protocol     string       `json:"protocol"`
	Available    bool         `json:"available"`
	Reason       string       `json:"reason,omitempty"`
	Capabilities Capabilities `json:"capabilities"`
}

type Event struct {
	EventID   string         `json:"eventId"`
	Type      string         `json:"type"`
	Text      string         `json:"text,omitempty"`
	Data      map[string]any `json:"data,omitempty"`
	CreatedAt string         `json:"createdAt,omitempty"`
}

type Emit func(kind, text string, data map[string]any) error

// Adapter controls one owned native conversation over a documented subprocess protocol.
// Open must negotiate before loading resumeID; never claim live process migration.
type Adapter interface {
	Open(context.Context, string) (nativeID string, capabilities Capabilities, err error)
	Prompt(context.Context, string) error
	// StartPrompt returns only after native submission, then reports terminal outcome.
	StartPrompt(context.Context, string) (<-chan error, error)
	Interrupt(context.Context) error
	Permission(context.Context, string, string) error
	Close() error
}

type Command struct {
	ID        string         `json:"id"`
	MachineID string         `json:"machineId"`
	SessionID string         `json:"sessionId"`
	Type      string         `json:"type"`
	Payload   map[string]any `json:"payload"`
	CreatedAt string         `json:"createdAt"`
}

func stringValue(m map[string]any, key string) string { v, _ := m[key].(string); return v }
func objectValue(m map[string]any, key string) map[string]any {
	v, _ := m[key].(map[string]any)
	return v
}
func boolValue(m map[string]any, key string) bool { v, _ := m[key].(bool); return v }
