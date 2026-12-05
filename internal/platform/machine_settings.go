package platform

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"
)

type MachineSettingsResult struct {
	Capacity        int   `json:"capacity"`
	SettingsVersion int64 `json:"settingsVersion"`
}

func (s *Store) MachineSettings(defaultCapacity int) MachineSettingsResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data.MachineSettings != nil {
		return *s.data.MachineSettings
	}
	return MachineSettingsResult{Capacity: defaultCapacity}
}

func (r *Runtime) machineSettings(c Command) error {
	var request struct {
		Capacity        *int      `json:"capacity"`
		ExpectedVersion *int64    `json:"expectedVersion"`
		InstanceID      string    `json:"instanceId"`
		ExpiresAt       time.Time `json:"expiresAt"`
	}
	raw, err := json.Marshal(c.Payload)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	code := ""
	if decoder.Decode(&request) != nil || request.Capacity == nil || *request.Capacity < 1 || *request.Capacity > 256 || request.ExpectedVersion == nil || *request.ExpectedVersion < 0 || *request.ExpectedVersion > maximumSettingsVersion || request.ExpiresAt.IsZero() {
		code = "INVALID_SETTINGS"
	} else if request.InstanceID != r.instance {
		code = "INSTANCE_CHANGED"
	} else if !time.Now().Before(request.ExpiresAt) {
		code = "SETTINGS_EXPIRED"
	}
	// Serialize admission with a capacity commit; existing handles are not evicted.
	r.mu.Lock()
	defer r.mu.Unlock()
	if code == "" && !time.Now().Before(request.ExpiresAt) {
		code = "SETTINGS_EXPIRED"
	}
	if code != "" {
		return r.store.Complete(c, map[string]any{"ok": false, "error": "The machine settings request is invalid or expired.", "settingsErrorCode": code})
	}
	return r.store.completeMachineSettings(c, *request.Capacity, *request.ExpectedVersion, r.cfg.Capacity)
}

func (s *Store) completeMachineSettings(c Command, capacity int, expected int64, defaultCapacity int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.data.Commands[c.ID]
	if !ok || record.Complete {
		return errors.New("unregistered or completed machine settings command")
	}
	current := MachineSettingsResult{Capacity: defaultCapacity}
	if s.data.MachineSettings != nil {
		current = *s.data.MachineSettings
	}
	result := map[string]any{"ok": true}
	code := ""
	if current.SettingsVersion != expected {
		code = "SETTINGS_CHANGED"
	} else if capacity != current.Capacity && current.SettingsVersion == maximumSettingsVersion {
		code = "SETTINGS_VERSION_EXHAUSTED"
	}
	previous := s.data
	commands := make(map[string]CommandRecord, len(previous.Commands))
	for id, saved := range previous.Commands {
		commands[id] = saved
	}
	s.data.Commands = commands
	s.data.Outbox = append([]Outgoing(nil), previous.Outbox...)
	if code != "" {
		result = map[string]any{"ok": false, "error": "The Node settings changed; reload the machine before retrying.", "settingsErrorCode": code}
	} else {
		if capacity != current.Capacity {
			current.Capacity = capacity
			current.SettingsVersion++
			s.data.MachineSettings = &current
		}
		result["settingsResult"] = current
	}
	record.Complete, record.Result = true, result
	s.data.Commands[c.ID] = record
	if err := s.appendLocked("/machines/"+c.MachineID+"/commands/"+c.ID+"/result", result); err != nil {
		s.data = previous
		return err
	}
	if err := s.saveLocked(); err != nil {
		s.data = previous
		return err
	}
	return nil
}
