package platform

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

func (r *Runtime) harnessSync(c Command) (HarnessSyncResult, error) {
	request, err := decodeSyncRequest(c.Payload)
	if err != nil {
		return HarnessSyncResult{}, err
	}
	if request.OperationID != c.ID || c.SessionID != "" {
		return HarnessSyncResult{}, errors.New("resource operation identity must match its sessionless command")
	}
	profile, err := r.profile(request.HarnessID)
	if err != nil {
		return HarnessSyncResult{}, err
	}
	// Failure to initialize optional file sync must not prevent normal native
	// conversations from starting. All sync commands share their own serial queue.
	r.resourceSyncOnce.Do(func() {
		if r.resourceSync == nil {
			r.resourceSync, r.resourceSyncErr = NewResourceSync(r.store.path)
		}
	})
	if r.resourceSyncErr != nil {
		return HarnessSyncResult{}, r.resourceSyncErr
	}
	ctx, cancel := context.WithTimeout(r.ctx, 25*time.Second)
	defer cancel()
	result, err := r.resourceSync.Handle(ctx, profile, c.Payload)
	if err != nil {
		return result, err
	}
	if result.Action != request.Action {
		return HarnessSyncResult{}, errors.New("resource sync returned a different operation action")
	}
	if result.Supported && ((result.Action == "apply" && result.AppliedHash != "") || (result.Action == "rollback" && result.RolledBack)) {
		r.staleResourceCatalogs(profile)
		if len(result.Warnings) < 20 {
			result.Warnings = appendOnce(result.Warnings, "Native files changed. Refresh this Harness's cached catalog or start a new native conversation to load updated skills and defaults.")
		}
	}
	raw, err := json.Marshal(result)
	if err != nil || len(raw) > 64<<10 {
		return HarnessSyncResult{}, errors.New("resource sync result exceeds its bounded metadata limit")
	}
	return result, nil
}

func (r *Runtime) staleResourceCatalogs(profile HarnessConfig) {
	prefix := profileFingerprint(profile) + "\x00"
	vendor := canonicalHarnessKey(profile, "")
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.catalogVersions == nil {
		r.catalogVersions = map[string]uint64{}
	}
	r.catalogVersions[catalogVersionKey(profile)]++
	for key, entry := range r.catalogs {
		// User targets are global to this native vendor, including other custom
		// profiles using the same native files. Their last-good model choices stay.
		if !strings.HasPrefix(key, prefix) && (vendor == "" || entry.Result.HarnessKey != vendor) {
			continue
		}
		entry.Result = staleCatalog(entry.Result)
		r.catalogs[key] = entry
	}
}
