package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"
)

func decodeAccountSyncRequest(payload map[string]any) (accountSyncRequest, error) {
	var request accountSyncRequest
	raw, err := json.Marshal(payload)
	if err != nil || len(raw) > 16<<10 {
		return request, errors.New("account sync command exceeds its metadata limit")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&request) != nil || !safeID.MatchString(request.OperationID) || !safeID.MatchString(request.HarnessID) {
		return request, errors.New("invalid account sync command metadata")
	}
	if _, present := payload["caseExecution"]; present {
		if _, err := executionOf(Command{Payload: payload}); err != nil || request.Action != "push" || request.AccountID == "" || request.AccountVersion < 1 {
			return request, errors.New("invalid Case account switch")
		}
	}
	switch request.Action {
	case "inspect", "pull", "push", "clear":
	case "rollback":
		if !syncOpaqueID.MatchString(request.BackupID) {
			return request, errors.New("account rollback requires a backup identity")
		}
	default:
		return request, errors.New("unsupported account sync action")
	}
	if request.AccountID != "" && !safeID.MatchString(request.AccountID) || request.AccountVersion < 0 || len(request.SelectedProviders) > 128 {
		return request, errors.New("invalid account sync account or provider selection")
	}
	for _, provider := range request.SelectedProviders {
		if !validConfigIdentity(provider) || len(provider) > 128 {
			return request, errors.New("invalid selected account provider")
		}
	}
	return request, nil
}

func (r *Runtime) accountSyncEngine() (*AccountSync, error) {
	r.accountSyncOnce.Do(func() {
		if r.accounts == nil {
			r.accounts, r.accountSyncErr = NewAccountSync(r.store.path)
		}
	})
	return r.accounts, r.accountSyncErr
}

// Runtime-only loader: no managed credential values enter HarnessConfig JSON,
// profileFingerprint, the main state store, or catalog keys.
func (r *Runtime) withAccountEnv(profile HarnessConfig) HarnessConfig {
	if r.store == nil {
		return profile
	}
	harnessID := profile.ID
	profile.accountEnv = func() (map[string]string, error) {
		engine, err := r.accountSyncEngine()
		if err != nil {
			return nil, err
		}
		return engine.ManagedEnv(harnessID)
	}
	return profile
}

func (r *Runtime) accountSync(c Command) (AccountSyncResult, error) {
	request, err := decodeAccountSyncRequest(c.Payload)
	if err != nil || c.SessionID != "" {
		return AccountSyncResult{}, errors.New("invalid sessionless account sync command")
	}
	// Native file operations work even when the optional vendor executable is
	// unavailable. CLI resolution belongs only to optional Codex inspection.
	var profile HarnessConfig
	for _, configured := range r.cfg.Harnesses {
		if configured.ID == request.HarnessID {
			profile = configured
			break
		}
	}
	if profile.ID == "" {
		return AccountSyncResult{}, errors.New("Harness is not configured on this Node")
	}
	if request.CaseExecution != nil {
		r.lifecycleMu.Lock()
		defer r.lifecycleMu.Unlock()
		r.mu.Lock()
		for _, s := range r.sessions {
			if !s.closed && s.harnessID == request.HarnessID {
				r.mu.Unlock()
				return AccountSyncResult{}, errors.New("Case account switch requires an idle harness")
			}
		}
		r.mu.Unlock()
	}
	engine, err := r.accountSyncEngine()
	if err != nil {
		return AccountSyncResult{}, err
	}
	ctx, cancel := context.WithTimeout(r.ctx, 25*time.Second)
	defer cancel()
	cwd := ""
	if len(r.cfg.Roots) > 0 {
		cwd = r.cfg.Roots[0]
	}
	result := AccountSyncResult{Action: request.Action, Vendor: accountVendor(profile), Supported: accountVendor(profile) != ""}
	switch request.Action {
	case "inspect", "pull":
		var state MachineAccountState
		state, err = engine.Inspect(ctx, profile, cwd)
		if err != nil {
			break
		}
		result.State, result.PathLabel = &state, state.PathLabel
		result.Summary = "Local account inspected."
		if request.Action == "pull" {
			r.setQuotaGeneration(profile.ID, "")
			var payload AccountPayloadEnvelope
			payload, err = engine.Capture(ctx, profile, request.SelectedProviders)
			if err != nil {
				break
			}
			state.LocalPayloadHash, err = payload.PayloadHash()
			if err != nil {
				break
			}
			result.State = &state
			result.AccountID, result.AccountVersion, _, err = r.client.UploadAccountSyncPayload(ctx, request.OperationID, payload, state)
			if err == nil {
				err = engine.RecordCapturedPayload(profile, payload)
			}
			result.Summary = "Local account captured into the cloud vault."
		}
	case "push":
		var payload AccountPayloadEnvelope
		var accountID string
		var version int
		payload, accountID, version, err = r.client.FetchAccountSyncPayload(ctx, request.OperationID)
		if err != nil {
			break
		}
		if request.AccountID != "" && request.AccountID != accountID || request.AccountVersion != 0 && request.AccountVersion != version {
			return result, errors.New("account payload identity or version changed")
		}
		r.setQuotaGeneration(profile.ID, "")
		result, err = engine.Apply(ctx, profile, payload, request.SelectedProviders, cwd)
		result.AccountID, result.AccountVersion = accountID, version
	case "clear":
		r.setQuotaGeneration(profile.ID, "")
		result, err = engine.Clear(ctx, profile, request.SelectedProviders, cwd)
	case "rollback":
		r.setQuotaGeneration(profile.ID, "")
		result, err = engine.Rollback(ctx, profile, request.BackupID, cwd)
	}
	if result.Action == "" {
		result.Action, result.Vendor, result.Supported = request.Action, accountVendor(profile), accountVendor(profile) != ""
	}
	if result.BackupID != "" {
		// Also invalidate after failed mutations: restoration may have changed the
		// files and the caller must not continue using a cached native catalog.
		r.staleResourceCatalogs(profile)
	}
	return result, err
}
