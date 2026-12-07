package platform

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"time"
)

func (r *Runtime) collectSessionCatalog(id string, session *ownedSession) {
	adapter, ok := session.adapter.(catalogAdapter)
	if !ok {
		return
	}
	if _, ok := adapter.(*ACP); ok {
		r.observeCatalog(id, session, adapter)
		return
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		r.observeCatalog(id, session, adapter)
	}()
}

func (r *Runtime) observeCatalog(id string, session *ownedSession, adapter catalogAdapter) {
	ctx, cancel := context.WithTimeout(session.ctx, 5*time.Second)
	defer cancel()
	result, err := adapter.Catalog(ctx)
	if err != nil || ctx.Err() != nil || !result.Capabilities.Models || len(result.Models) == 0 {
		return
	}
	profile, err := r.profile(session.harnessID)
	if err != nil {
		return
	}
	if result.HarnessKey == "" {
		result.HarnessKey = canonicalHarnessKey(profile, "")
	}

	models := slices.Clone(result.Models)
	data := map[string]any{
		"openId": session.catalogOpenID, "harnessKey": result.HarnessKey, "defaultModelId": result.DefaultModelID,
		"capabilities": InspectionCapabilities{Models: result.Capabilities.Models, ModelSelection: result.Capabilities.ModelSelection},
		"models":       models,
	}
	for i := range models {
		models[i].IsDefault = models[i].ID == result.DefaultModelID
	}
	if result.Catalog != nil && profile.Protocol != "codex-app-server" {
		for _, model := range models {
			if model.ID == result.Catalog.ModelID && model.ConfigOptions != nil {
				data["modelId"], data["configOptions"] = model.ID, model.ConfigOptions
				break
			}
		}
	}
	raw, err := json.Marshal(data)
	if err != nil || len(raw) > 120<<10 {
		return
	}
	hash := sha256.Sum256(raw)
	session.observationMu.Lock()
	defer session.observationMu.Unlock()
	if hash == session.observationHash || ctx.Err() != nil {
		return
	}
	data["fetchedAt"] = time.Now().UTC().Format(time.RFC3339Nano)
	event := Event{EventID: randomID(), Type: "catalog_observed", Data: data, CreatedAt: data["fetchedAt"].(string)}
	if r.offerCatalogObservation(id, event) {
		session.observationHash = hash
	}
}

func (r *Runtime) liveSessionCatalog(ctx context.Context, request InspectionRequest, cwd string) (InspectionResult, bool) {
	session, err := r.session(request.SessionID)
	if err != nil || session.harnessID != request.HarnessID || session.projectID != request.ProjectID || !sameDirectory(session.cwd, cwd) {
		return InspectionResult{}, false
	}
	adapter, ok := session.adapter.(catalogAdapter)
	if !ok {
		return InspectionResult{}, false
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result, err := adapter.Catalog(ctx)
	if err != nil || !result.Capabilities.Models || len(result.Models) == 0 {
		return InspectionResult{}, false
	}
	if request.ModelID != "" {
		_, isPi := adapter.(*Pi)
		var loaded bool
		for _, model := range result.Models {
			if model.ID == request.ModelID && model.ConfigOptions != nil && (!isPi || model.ConfigOptionsLoaded) {
				result.ConfigOptions = model.ConfigOptions
				loaded = true
				break
			}
		}
		if !loaded {
			return InspectionResult{}, false
		}
	}
	if result.HarnessKey == "" {
		profile, err := r.profile(request.HarnessID)
		if err != nil {
			return InspectionResult{}, false
		}
		result.HarnessKey = canonicalHarnessKey(profile, "")
	}
	if result.Catalog == nil {
		result.Catalog = &CatalogMetadata{}
	}
	result.Catalog.State, result.Catalog.Activity = "ready", "idle"
	if request.ModelID != "" {
		result.Catalog.ModelID = request.ModelID
	}
	result.Catalog.FetchedAt = time.Now().UTC().Format(time.RFC3339Nano)
	result, err = boundedInspection(result, nil)
	return result, err == nil
}

// One best-effort sender coalesces queued observations per session. Optional
// traffic never enters the durable command/event FIFO.
func (r *Runtime) offerCatalogObservation(session string, event Event) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return false
	}
	if r.observations == nil {
		r.observations = map[string]Event{}
	}
	if _, exists := r.observations[session]; !exists && len(r.observations) >= 32 {
		return false
	}
	r.observations[session] = event
	if !r.observationRunning {
		r.observationRunning = true
		r.wg.Add(1)
		go r.deliverCatalogObservations()
	}
	return true
}

func (r *Runtime) deliverCatalogObservations() {
	defer r.wg.Done()
	for {
		r.mu.Lock()
		if len(r.observations) == 0 || r.ctx.Err() != nil {
			clear(r.observations)
			r.observationRunning = false
			r.mu.Unlock()
			return
		}
		var id string
		var event Event
		for session, entry := range r.observations {
			id, event = session, entry
			break
		}
		delete(r.observations, id)
		r.mu.Unlock()
		machine, token := r.store.Credentials()
		ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		var response struct {
			Dropped bool `json:"dropped"`
		}
		err := r.client.request(ctx, "POST", "/machines/"+machine+"/sessions/"+id+"/catalog-observed", token, event, &response)
		cancel()
		if err != nil || response.Dropped {
			slog.Debug("session catalog observation discarded", "sessionId", id)
		}
	}
}

func legacyCatalogOnly(item Outgoing) bool {
	if !strings.HasSuffix(item.Path, "/events") || !bytes.Contains(item.Body, []byte(`"catalog_observed"`)) {
		return false
	}
	var batch struct{ Events []struct{ Type string } }
	if json.Unmarshal(item.Body, &batch) != nil || len(batch.Events) == 0 {
		return false
	}
	for _, event := range batch.Events {
		if event.Type != "catalog_observed" {
			return false
		}
	}
	return true
}
