package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

type cachedCatalog struct {
	Result InspectionResult
	Access uint64
}

type catalogSnapshot struct {
	Key      string
	Versions map[string]uint64
}

func catalogVersionKey(profile HarnessConfig) string {
	if vendor := canonicalHarnessKey(profile, ""); vendor != "" {
		return vendor
	}
	return profileFingerprint(profile)
}

func (r *Runtime) catalogSnapshot(profile HarnessConfig) catalogSnapshot {
	key := catalogVersionKey(profile)
	r.mu.Lock()
	defer r.mu.Unlock()
	versions := make(map[string]uint64, len(r.catalogVersions))
	for k, v := range r.catalogVersions {
		versions[k] = v
	}
	return catalogSnapshot{Key: key, Versions: versions}
}

func staleCatalog(result InspectionResult) InspectionResult {
	metadata := CatalogMetadata{}
	if result.Catalog != nil {
		metadata = *result.Catalog
	}
	metadata.State = "stale"
	metadata.Error = "Native resource files changed. Refresh the cached Harness catalog."
	result.Catalog = &metadata
	return result
}

func canonicalHarnessKey(profile HarnessConfig, agentName string) string {
	switch profile.Protocol {
	case "codex-app-server":
		return "codex-app-server:codex"
	case "pi-rpc":
		return "pi-rpc:pi"
	}
	name := strings.TrimSuffix(strings.TrimSuffix(strings.ToLower(filepath.Base(profile.Command)), ".exe"), ".cmd")
	known := map[string]string{"agy": "antigravity", "claude-agent-acp": "claude", "opencode": "opencode", "copilot": "copilot", "qwen": "qwen"}
	if vendor, ok := known[name]; ok {
		return "acp:" + vendor
	}
	// A custom wrapper's display name is not a reliable vendor identity.
	// Only a native initialize response can identify an otherwise unknown ACP.
	agent := strings.ToLower(strings.TrimSpace(agentName))
	for _, entry := range []struct{ native, vendor string }{{"antigravity acp server", "antigravity"}, {"claude agent acp", "claude"}, {"claude-agent-acp", "claude"}, {"opencode", "opencode"}, {"qwen-code", "qwen"}} {
		if agent == entry.native {
			return "acp:" + entry.vendor
		}
	}
	return ""
}

func cloneInspection(result InspectionResult) InspectionResult {
	raw, _ := json.Marshal(result)
	var clone InspectionResult
	_ = json.Unmarshal(raw, &clone)
	return clone
}

func catalogKey(profile HarnessConfig, cwd, project, model string) string {
	return profileFingerprint(profile) + "\x00" + cwd + "\x00" + project + "\x00" + model
}

func (r *Runtime) cachedCatalog(key string) (InspectionResult, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.catalogs[key]
	if !ok {
		return InspectionResult{}, false
	}
	r.catalogClock++
	entry.Access = r.catalogClock
	r.catalogs[key] = entry
	return cloneInspection(entry.Result), true
}

func (r *Runtime) saveCatalog(key string, result InspectionResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saveCatalogLocked(key, result)
}

func (r *Runtime) saveCatalogSnapshot(key string, result InspectionResult, snapshot catalogSnapshot) InspectionResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.catalogVersions[snapshot.Key] != snapshot.Versions[snapshot.Key] || result.HarnessKey != "" && r.catalogVersions[result.HarnessKey] != snapshot.Versions[result.HarnessKey] {
		result = staleCatalog(result)
	}
	r.saveCatalogLocked(key, result)
	return result
}

func (r *Runtime) saveCatalogLocked(key string, result InspectionResult) {
	if r.catalogs == nil {
		r.catalogs = map[string]cachedCatalog{}
	}
	if len(r.catalogs) >= 128 {
		if _, exists := r.catalogs[key]; !exists {
			oldest := ""
			var access uint64 = ^uint64(0)
			for k, entry := range r.catalogs {
				if entry.Access < access {
					oldest, access = k, entry.Access
				}
			}
			delete(r.catalogs, oldest)
		}
	}
	r.catalogClock++
	r.catalogs[key] = cachedCatalog{Result: cloneInspection(result), Access: r.catalogClock}
}

func hasInspectionCapability(caps InspectionCapabilities) bool {
	return caps.Models || caps.Skills || caps.Commands || caps.NativeSessions || caps.NativeHistory || caps.ModelSelection || caps.Account
}

func catalogFailure(previous InspectionResult, hasPrevious bool, modelID, attempt string, err error) InspectionResult {
	if !hasPrevious {
		previous = emptyInspection("catalog")
	}
	code, message := "startup_failed", "Native catalog refresh failed; check local Harness startup."
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		code, message = "timeout", "Native catalog refresh exceeded its bounded startup budget."
	case modelUnavailable(err):
		code, message = "model_unavailable", "This native account no longer advertises the requested model."
	case unsupportedRPC(err), strings.Contains(err.Error(), "did not advertise model choices"), strings.Contains(err.Error(), "did not publish a complete model catalog"):
		code, message = "unsupported", "This Harness did not publish model choices through its public protocol."
	default:
		if failure := classifyAccountFailure(err, "", false); failure != nil && failure.Kind == "auth_required" {
			code, message = "auth_required", "Sign in to the local Harness or synchronize its account before refreshing models."
		}
	}
	for _, safe := range []string{
		"native model catalog exceeds",
		"native model catalog pagination did not complete",
		"Pi model catalog exceeds",
		"native catalog exceeds",
		"This ACP session did not advertise model choices",
		"the native Harness did not publish a complete model catalog",
	} {
		if strings.HasPrefix(err.Error(), safe) {
			message = shortText(err.Error(), 1024)
		}
	}
	metadata := &CatalogMetadata{State: "unloaded", Activity: "failed", ErrorCode: code, ModelID: modelID, LastAttemptAt: attempt, Error: message}
	if hasPrevious {
		metadata.State = "stale"
		if previous.Catalog != nil {
			metadata.ModelID = previous.Catalog.ModelID
			metadata.FetchedAt = previous.Catalog.FetchedAt
		}
	}
	previous.Catalog = metadata
	if !hasInspectionCapability(previous.Capabilities) && len(previous.Warnings) == 0 {
		previous.Warnings = []string{message}
	}
	return previous
}

// jsonHasDuplicateKeys rejects duplicate object keys, non-object/invalid JSON,
// trailing values, or excessively nested structures before normalization.
func jsonHasDuplicateKeys(raw []byte) bool {
	type frame struct {
		isObject  bool
		keys      map[string]bool
		expectKey bool
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	stack := make([]frame, 0, 8)
	rootValues := 0
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return len(stack) != 0 || rootValues != 1
		}
		if err != nil {
			return true
		}
		if len(stack) == 0 {
			rootValues++
			if rootValues > 1 {
				return true
			}
		}
		switch v := tok.(type) {
		case json.Delim:
			switch v {
			case '{':
				if len(stack) > 0 && stack[len(stack)-1].isObject && stack[len(stack)-1].expectKey {
					return true
				}
				if len(stack) >= 16 {
					return true
				}
				stack = append(stack, frame{isObject: true, keys: map[string]bool{}, expectKey: true})
			case '[':
				if len(stack) > 0 && stack[len(stack)-1].isObject && stack[len(stack)-1].expectKey {
					return true
				}
				if len(stack) >= 16 {
					return true
				}
				stack = append(stack, frame{isObject: false})
			case '}', ']':
				if len(stack) == 0 {
					return true
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].isObject {
					stack[len(stack)-1].expectKey = true
				}
			default:
				return true
			}
		case string:
			if len(stack) > 0 && stack[len(stack)-1].isObject {
				top := &stack[len(stack)-1]
				if top.expectKey {
					if top.keys[v] {
						return true
					}
					top.keys[v] = true
					top.expectKey = false
				} else {
					top.expectKey = true
				}
			}
		default:
			if len(stack) > 0 && stack[len(stack)-1].isObject {
				top := &stack[len(stack)-1]
				if top.expectKey {
					return true
				}
				top.expectKey = true
			}
		}
	}
}

func isExplicitEmptyJSONArray(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return false
	}
	return items != nil && len(items) == 0
}

func decodeOptionalStrictString(raw json.RawMessage, maxLen int) (string, bool) {
	if len(raw) == 0 {
		return "", true
	}
	var value *string
	if err := json.Unmarshal(raw, &value); err != nil || value == nil {
		return "", false
	}
	s := *value
	if s == "" || len(s) > maxLen || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
		return "", false
	}
	return s, true
}

// normalizeLegacyColdCatalogAck repairs only the exact pre-fix durable outbox
// ACK shape produced by emptyInspection("catalog") + catalogFailure(hasPrevious=false):
// ok:true, kind:"catalog", all 6 capabilities explicitly false, models/tokens/nativeSessions
// explicitly [], warnings absent, unloaded state with an explicit error.
// It never mutates other payloads, deletes outbox entries, or replays commands.
func normalizeLegacyColdCatalogAck(path string, body json.RawMessage) json.RawMessage {
	if len(body) == 0 || len(body) > 1<<20 || !utf8.Valid(body) {
		return body
	}
	parts := strings.Split(path, "/")
	if len(parts) != 6 || parts[0] != "" || parts[1] != "machines" || !safeID.MatchString(parts[2]) || parts[3] != "commands" || !safeID.MatchString(parts[4]) || parts[5] != "result" {
		return body
	}
	if jsonHasDuplicateKeys(body) {
		return body
	}
	type legacyCapabilities struct {
		Models         *bool `json:"models"`
		Skills         *bool `json:"skills"`
		Commands       *bool `json:"commands"`
		NativeSessions *bool `json:"nativeSessions"`
		NativeHistory  *bool `json:"nativeHistory"`
		ModelSelection *bool `json:"modelSelection"`
	}
	type legacyCatalog struct {
		State         *string         `json:"state"`
		ModelID       json.RawMessage `json:"modelId"`
		FetchedAt     json.RawMessage `json:"fetchedAt"`
		LastAttemptAt json.RawMessage `json:"lastAttemptAt"`
		Error         *string         `json:"error"`
	}
	type legacyData struct {
		Kind           *string             `json:"kind"`
		Capabilities   *legacyCapabilities `json:"capabilities"`
		Models         json.RawMessage     `json:"models"`
		Tokens         json.RawMessage     `json:"tokens"`
		NativeSessions json.RawMessage     `json:"nativeSessions"`
		NativeSession  json.RawMessage     `json:"nativeSession"`
		NextCursor     json.RawMessage     `json:"nextCursor"`
		Warnings       json.RawMessage     `json:"warnings"`
		ConfigOptions  json.RawMessage     `json:"configOptions"`
		Catalog        *legacyCatalog      `json:"catalog"`
		HarnessKey     json.RawMessage     `json:"harnessKey"`
	}
	var ack struct {
		OK   *bool       `json:"ok"`
		Data *legacyData `json:"data"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&ack); err != nil {
		return body
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return body
	}
	if ack.OK == nil || !*ack.OK || ack.Data == nil {
		return body
	}
	data := ack.Data
	if data.Kind == nil || *data.Kind != "catalog" || data.Capabilities == nil {
		return body
	}
	caps := data.Capabilities
	if caps.Models == nil || *caps.Models ||
		caps.Skills == nil || *caps.Skills ||
		caps.Commands == nil || *caps.Commands ||
		caps.NativeSessions == nil || *caps.NativeSessions ||
		caps.NativeHistory == nil || *caps.NativeHistory ||
		caps.ModelSelection == nil || *caps.ModelSelection {
		return body
	}
	if !isExplicitEmptyJSONArray(data.Models) || !isExplicitEmptyJSONArray(data.Tokens) || !isExplicitEmptyJSONArray(data.NativeSessions) {
		return body
	}
	if len(data.Warnings) != 0 || len(data.NativeSession) != 0 || len(data.NextCursor) != 0 || len(data.ConfigOptions) != 0 {
		return body
	}
	harnessKey, ok := decodeOptionalStrictString(data.HarnessKey, 128)
	if !ok {
		return body
	}
	if data.Catalog == nil || data.Catalog.State == nil || *data.Catalog.State != "unloaded" || len(data.Catalog.FetchedAt) != 0 || data.Catalog.Error == nil {
		return body
	}
	modelID, ok := decodeOptionalStrictString(data.Catalog.ModelID, 256)
	if !ok {
		return body
	}
	lastAttemptAt, ok := decodeOptionalStrictString(data.Catalog.LastAttemptAt, 128)
	if !ok {
		return body
	}
	if lastAttemptAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, lastAttemptAt); err != nil {
			return body
		}
	}
	errMsg := *data.Catalog.Error
	if errMsg == "" || len(errMsg) > 4096 || !utf8.ValidString(errMsg) || strings.ContainsRune(errMsg, 0) {
		return body
	}
	repaired := emptyInspection("catalog")
	repaired.HarnessKey = harnessKey
	repaired.Warnings = []string{errMsg}
	repaired.Catalog = &CatalogMetadata{
		State:         "unloaded",
		ModelID:       modelID,
		LastAttemptAt: lastAttemptAt,
		Error:         errMsg,
	}
	normalized, err := json.Marshal(struct {
		OK   bool             `json:"ok"`
		Data InspectionResult `json:"data"`
	}{OK: true, Data: repaired})
	if err != nil || len(normalized) > 1<<20 {
		return body
	}
	return normalized
}

func (r *Runtime) catalogInspection(ctx context.Context, profile HarnessConfig, cwd string, request InspectionRequest) (InspectionResult, error) {
	// Inspection commands already use a dedicated serial worker. Keeping cache
	// lookup and refresh in that worker avoids duplicate native initialization.
	key := catalogKey(profile, cwd, request.ProjectID, request.ModelID)
	snapshot := r.catalogSnapshot(profile)
	previous, hasPrevious := r.cachedCatalog(key)
	if hasPrevious && !request.ForceRefresh {
		return previous, nil
	}
	if profile.Protocol == "acp" && !request.ForceRefresh {
		// Reading an already-owned adapter never creates or changes a session.
		r.mu.Lock()
		var existing []struct {
			adapter  catalogAdapter
			snapshot catalogSnapshot
		}
		for _, s := range r.sessions {
			if s.ready && !s.closed && s.harnessID == profile.ID && s.cwd == cwd && s.projectID == request.ProjectID {
				if adapter, ok := s.adapter.(catalogAdapter); ok {
					existing = append(existing, struct {
						adapter  catalogAdapter
						snapshot catalogSnapshot
					}{adapter, s.catalogSnapshot})
				}
			}
		}
		r.mu.Unlock()
		for _, active := range existing {
			result, err := active.adapter.Catalog(ctx)
			if err == nil && result.Capabilities.Models && (request.ModelID == "" || result.Catalog != nil && result.Catalog.ModelID == request.ModelID) {
				if result.HarnessKey == "" {
					result.HarnessKey = canonicalHarnessKey(profile, "")
				}
				if result.Catalog == nil {
					result.Catalog = &CatalogMetadata{}
				}
				result.Catalog.State = "ready"
				result.Catalog.FetchedAt = time.Now().UTC().Format(time.RFC3339Nano)
				if result, err = boundedInspection(result, nil); err == nil {
					result = r.saveCatalogSnapshot(key, result, active.snapshot)
					return result, nil
				}
			}
		}
		result := emptyInspection("catalog")
		if request.ModelID != "" {
			if base, ok := r.cachedCatalog(catalogKey(profile, cwd, request.ProjectID, "")); ok {
				result = base
				result.ConfigOptions = nil
				for i := range result.Models {
					result.Models[i].ConfigOptions = nil
				}
			}
		}
		result.HarnessKey = canonicalHarnessKey(profile, "")
		result.Catalog = &CatalogMetadata{State: "unloaded", ModelID: request.ModelID}
		result.Warnings = appendOnce(result.Warnings, "Refresh this Harness on the machine page to load choices for this native model. Catalog caches reset when the Node restarts.")
		return result, nil
	}
	attempt := time.Now().UTC().Format(time.RFC3339Nano)
	result, err := inspectNative(ctx, profile, cwd, request)
	if err == nil && request.ModelID != "" {
		known := false
		for _, model := range result.Models {
			if model.ID == request.ModelID {
				known = true
				break
			}
		}
		if !known {
			err = unavailableModel("requested native model is no longer present in its public catalog")
		}
		if result.Catalog != nil && result.Catalog.ModelID != "" && result.Catalog.ModelID != request.ModelID {
			err = errors.New("native model changed while inspecting its configuration choices")
		}
	}
	if err == nil && !result.Capabilities.Models {
		err = errors.New("the native Harness did not publish a complete model catalog")
		if len(result.Warnings) > 0 {
			err = errors.New(shortText(strings.Join(result.Warnings, " "), 1024))
		}
	}
	if err == nil {
		if result.HarnessKey == "" {
			result.HarnessKey = canonicalHarnessKey(profile, "")
		}
		if result.Catalog == nil {
			result.Catalog = &CatalogMetadata{ModelID: request.ModelID}
		}
		result.Catalog.State = "ready"
		result.Catalog.FetchedAt = time.Now().UTC().Format(time.RFC3339Nano)
		result.Catalog.LastAttemptAt = attempt
		result, err = boundedInspection(result, nil)
	}
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return InspectionResult{}, ctx.Err()
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = context.DeadlineExceeded
		}
		result = catalogFailure(previous, hasPrevious, request.ModelID, attempt, err)
		if result.HarnessKey == "" {
			result.HarnessKey = canonicalHarnessKey(profile, "")
		}
		if hasPrevious {
			result = r.saveCatalogSnapshot(key, result, snapshot)
		}
		return result, nil
	}
	result = r.saveCatalogSnapshot(key, result, snapshot)
	if result.Catalog.ModelID != "" {
		result = r.saveCatalogSnapshot(catalogKey(profile, cwd, request.ProjectID, result.Catalog.ModelID), result, snapshot)
	}
	return result, nil
}
