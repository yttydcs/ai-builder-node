package platform

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"
)

type accountQuotaKey struct{ harness, account, hash, generation string }

type accountQuotaReport struct {
	BindingGeneration string               `json:"bindingGeneration"`
	HarnessID         string               `json:"harnessId"`
	AccountID         string               `json:"accountId"`
	PayloadHash       string               `json:"payloadHash"`
	Plan              string               `json:"plan,omitempty"`
	Quotas            []NativeAccountQuota `json:"quotas"`
	CheckedAt         string               `json:"checkedAt"`
}

func (r *Runtime) setQuotaGeneration(harness, generation string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.quotaGeneration == nil {
		r.quotaGeneration = map[string]string{}
	}
	r.quotaGeneration[harness] = generation
	for key, cancel := range r.quotaJobs {
		if key.harness == harness && key.generation != generation {
			cancel()
		}
	}
}

func (r *Runtime) quotaGenerationCurrent(key accountQuotaKey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.quotaGeneration[key.harness] == key.generation
}

func (r *Runtime) scheduleAccountQuota(command Command, result AccountSyncResult) {
	if result.State == nil || !syncValidHash(result.State.LocalPayloadHash) || !safeID.MatchString(result.AccountID) {
		return
	}
	profile, err := r.profile(stringValue(command.Payload, "harnessId"))
	if err != nil || result.Vendor != "antigravity" && result.Vendor != "codex" {
		return
	}
	key := accountQuotaKey{profile.ID, result.AccountID, result.State.LocalPayloadHash, command.ID}
	r.setQuotaGeneration(profile.ID, command.ID)
	r.mu.Lock()
	if r.quotaJobs == nil {
		r.quotaJobs = map[accountQuotaKey]context.CancelFunc{}
	}
	_, duplicate := r.quotaJobs[key]
	if duplicate || len(r.quotaJobs) >= 16 {
		r.mu.Unlock()
		return
	}
	ctx, cancel := context.WithTimeout(r.ctx, 25*time.Second)
	r.quotaJobs[key] = cancel
	r.mu.Unlock()
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer func() { r.mu.Lock(); delete(r.quotaJobs, key); r.mu.Unlock() }()
		defer cancel()
		engine, err := r.accountSyncEngine()
		if err != nil {
			return
		}
		var quota antigravityQuotaResult
		for attempt := 0; attempt < 3; attempt++ {
			if !r.quotaGenerationCurrent(key) || ctx.Err() != nil {
				return
			}
			quota, err = engine.quotaForPush(ctx, profile, r.cfg.Roots, key.hash)
			if err == nil {
				break
			}
			if !errors.Is(err, errQuotaTransient) || attempt == 2 || !wait(ctx, time.Duration(attempt+1)*300*time.Millisecond) {
				break
			}
		}
		if err != nil {
			slog.Debug("could not refresh account quota after push", "harnessId", key.harness)
			return
		}
		if len(quota.Quotas) == 0 || ctx.Err() != nil || !r.quotaGenerationCurrent(key) {
			return
		}
		report := accountQuotaReport{BindingGeneration: key.generation, HarnessID: key.harness, AccountID: key.account, PayloadHash: key.hash,
			Plan: shortText(quota.Plan, 4096), Quotas: quota.Quotas, CheckedAt: engine.now().UTC().Format(time.RFC3339Nano)}
		for !r.store.commandResultDelivered(command) {
			if !r.quotaGenerationCurrent(key) || !wait(ctx, 150*time.Millisecond) {
				return
			}
		}
		if ctx.Err() != nil || !r.quotaGenerationCurrent(key) {
			return
		}
		machine, token := r.store.Credentials()
		if machine != command.MachineID || token == "" {
			return
		}
		if err := r.client.request(ctx, http.MethodPost, "/machines/"+machine+"/account-quota", token, report, nil); err != nil && ctx.Err() == nil {
			var response *ControllerError
			status := 0
			if errors.As(err, &response) {
				status = response.Status
			}
			slog.Warn("could not deliver optional account quota report", "harnessId", key.harness, "status", status)
		}
	}()
}

func (s *AccountSync) quotaForPush(ctx context.Context, profile HarnessConfig, roots []string, hash string) (antigravityQuotaResult, error) {
	if accountVendor(profile) == "antigravity" {
		token, err := s.quotaOAuthSnapshot(profile, hash)
		if err != nil || token == "" {
			return antigravityQuotaResult{}, err
		}
		// Never launch a token-refresh CLI here: it could modify credentials
		// belonging to a newer push on the same Worker.
		return s.queryAntigravityQuota(ctx, profile, accountSyncPaths{}, "", token, false)
	}
	if len(roots) == 0 || s.inspectCodex == nil {
		return antigravityQuotaResult{}, nil
	}
	verify := func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		state, err := s.inspectAccount(ctx, profile, roots[0], false)
		return err == nil && state.LocalPayloadHash == hash
	}
	if !verify() {
		return antigravityQuotaResult{}, nil
	}
	executable, err := resolveExecutable(profile.Command, true)
	if err != nil {
		return antigravityQuotaResult{}, err
	}
	profile.Command = executable
	inspect := s.inspectCodexQuota
	if inspect == nil {
		inspect = s.inspectCodex
	}
	result, err := inspect(ctx, profile, roots[0])
	if err != nil || result.Account == nil || !verify() {
		return antigravityQuotaResult{}, err
	}
	return antigravityQuotaResult{Plan: result.Account.Plan, Quotas: result.Account.Quotas}, nil
}

func (s *AccountSync) quotaOAuthSnapshot(profile HarnessConfig, hash string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	paths, err := s.resolve(profile)
	if err != nil {
		return "", err
	}
	env, err := s.managedEnv(profile.ID)
	if err != nil {
		return "", err
	}
	payload, _, err := s.capture(profile, paths, env, nil)
	if errors.Is(err, errAccountNotPortable) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if payload.Format != "antigravity_oauth_token_v1" {
		return "", nil
	}
	observed, err := s.observedPayloadHash(profile, payload)
	if err != nil || observed != hash {
		return "", err
	}
	return payload.Token, nil
}
