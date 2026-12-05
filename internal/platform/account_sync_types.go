package platform

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

const accountPayloadMaxBytes = 128 << 10

// AccountPayloadEnvelope is transferred only over the Node Bearer payload API.
// It must never be included in a command result or the main Node store.
type AccountPayloadEnvelope struct {
	Version      int                        `json:"version"`
	Vendor       string                     `json:"vendor"`
	AuthKind     string                     `json:"authKind"`
	Format       string                     `json:"format"`
	Providers    map[string]json.RawMessage `json:"providers,omitempty"`
	RawJSON      json.RawMessage            `json:"rawJson,omitempty"`
	Token        string                     `json:"token,omitempty"`
	ConfigFields map[string]string          `json:"configFields,omitempty"`
}

type AccountSyncCapabilities struct {
	Vendor            string   `json:"vendor"`
	Strategy          string   `json:"strategy"`
	CanInspect        bool     `json:"canInspect"`
	CanInspectQuota   bool     `json:"canInspectQuota"`
	CanPull           bool     `json:"canPull"`
	CanPush           bool     `json:"canPush"`
	PushModes         []string `json:"pushModes"`
	PullBlockedReason string   `json:"pullBlockedReason,omitempty"`
	PushBlockedReason string   `json:"pushBlockedReason,omitempty"`
}

type AccountProvider struct {
	ID       string `json:"id"`
	AuthKind string `json:"authKind"`
	Portable bool   `json:"portable"`
	Note     string `json:"note,omitempty"`
}

type MachineAccountState struct {
	Vendor           string                  `json:"vendor"`
	Status           string                  `json:"status"`
	AuthKind         string                  `json:"authKind"`
	AuthType         string                  `json:"authType,omitempty"`
	StorageMode      string                  `json:"storageMode"`
	PathLabel        string                  `json:"pathLabel,omitempty"`
	Email            string                  `json:"email,omitempty"`
	AccountID        string                  `json:"accountId,omitempty"`
	Plan             string                  `json:"plan,omitempty"`
	Providers        []AccountProvider       `json:"providers,omitempty"`
	EnvOverrides     []string                `json:"envOverrides,omitempty"`
	LocalPayloadHash string                  `json:"localPayloadHash,omitempty"`
	QuotaStatus      string                  `json:"quotaStatus"`
	Quotas           []NativeAccountQuota    `json:"quotas"`
	Capabilities     AccountSyncCapabilities `json:"capabilities"`
	Warnings         []string                `json:"warnings,omitempty"`
	CheckedAt        string                  `json:"checkedAt"`
}

type AccountSyncResult struct {
	Action         string               `json:"action"`
	Vendor         string               `json:"vendor"`
	Supported      bool                 `json:"supported"`
	Applied        bool                 `json:"applied"`
	RolledBack     bool                 `json:"rolledBack"`
	Cleared        bool                 `json:"cleared"`
	AccountID      string               `json:"accountId,omitempty"`
	AccountVersion int                  `json:"accountVersion,omitempty"`
	BackupID       string               `json:"backupId,omitempty"`
	PathLabel      string               `json:"pathLabel,omitempty"`
	PushMode       string               `json:"pushMode,omitempty"`
	Summary        string               `json:"summary"`
	Warnings       []string             `json:"warnings,omitempty"`
	State          *MachineAccountState `json:"state,omitempty"`
}

type accountSyncRequest struct {
	OperationID       string   `json:"operationId"`
	Action            string   `json:"action"`
	HarnessID         string   `json:"harnessId"`
	AccountID         string   `json:"accountId,omitempty"`
	AccountVersion    int      `json:"accountVersion,omitempty"`
	SelectedProviders []string `json:"selectedProviders,omitempty"`
	BackupID          string   `json:"backupId,omitempty"`
}

func accountJSONObject(raw []byte) (map[string]json.RawMessage, error) {
	var result map[string]json.RawMessage
	if json.Unmarshal(raw, &result) != nil || result == nil {
		return nil, errors.New("account credentials must contain a JSON object")
	}
	return result, nil
}

func normalizedAccountJSON(raw json.RawMessage) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if decoder.Decode(&value) != nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid account payload JSON")
	}
	return json.Marshal(value)
}

func canonicalAccountPayload(payload AccountPayloadEnvelope) ([]byte, error) {
	// Normalize embedded RawMessages as well as the outer envelope: json.Marshal
	// alone compacts RawMessage whitespace but does not sort its object keys.
	var err error
	if len(payload.RawJSON) != 0 {
		payload.RawJSON, err = normalizedAccountJSON(payload.RawJSON)
		if err != nil {
			return nil, err
		}
	}
	if payload.Providers != nil {
		providers := make(map[string]json.RawMessage, len(payload.Providers))
		for key, raw := range payload.Providers {
			providers[key], err = normalizedAccountJSON(raw)
			if err != nil {
				return nil, err
			}
		}
		payload.Providers = providers
	}
	raw, err := json.Marshal(payload)
	if err != nil || len(raw) > accountPayloadMaxBytes {
		return nil, errors.New("account payload exceeds the 128 KiB JSON limit")
	}
	return raw, nil
}

func (payload AccountPayloadEnvelope) PayloadHash() (string, error) {
	raw, err := canonicalAccountPayload(payload)
	if err != nil {
		return "", err
	}
	return syncHash(raw), nil
}
