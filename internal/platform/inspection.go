package platform

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

type InspectionRequest struct {
	HarnessID       string `json:"harnessId"`
	Cwd             string `json:"cwd"`
	Kind            string `json:"kind"`
	NativeSessionID string `json:"nativeSessionId,omitempty"`
	Cursor          string `json:"cursor,omitempty"`
	Limit           int    `json:"limit,omitempty"`
	ProjectID       string `json:"projectId,omitempty"`
	ScopeCwd        string `json:"scopeCwd,omitempty"`
	SessionID       string `json:"sessionId,omitempty"`
	ForceRefresh    bool   `json:"forceRefresh,omitempty"`
	AllowColdProbe  bool   `json:"allowColdProbe,omitempty"`
	ModelID         string `json:"modelId,omitempty"`
}

type InspectionCapabilities struct {
	Models         bool `json:"models"`
	Skills         bool `json:"skills"`
	Commands       bool `json:"commands"`
	NativeSessions bool `json:"nativeSessions"`
	NativeHistory  bool `json:"nativeHistory"`
	ModelSelection bool `json:"modelSelection"`
	Account        bool `json:"account,omitempty"`
}

type NativeModel struct {
	ConfigOptionsLoaded bool                 `json:"configOptionsLoaded,omitempty"`
	ID                  string               `json:"id"`
	Name                string               `json:"name"`
	Description         string               `json:"description,omitempty"`
	IsDefault           bool                 `json:"isDefault,omitempty"`
	Hidden              bool                 `json:"hidden,omitempty"`
	ConfigOptions       []NativeConfigOption `json:"configOptions,omitzero"`
}

type InputToken struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"`
	Prefix      string `json:"prefix"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	InsertText  string `json:"insertText"`
}

type NativeSessionSummary struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	Cwd       string `json:"cwd"`
	UpdatedAt string `json:"updatedAt,omitempty"`
}

type NativeMessage struct {
	Role string `json:"role"`
	Text string `json:"text"`
}

type NativeSessionDetail struct {
	NativeSessionSummary
	Messages []NativeMessage `json:"messages"`
}

type InspectionResult struct {
	DefaultModelID string                 `json:"defaultModelId,omitempty"`
	Kind           string                 `json:"kind"`
	Capabilities   InspectionCapabilities `json:"capabilities"`
	Models         []NativeModel          `json:"models"`
	Tokens         []InputToken           `json:"tokens"`
	NativeSessions []NativeSessionSummary `json:"nativeSessions"`
	NativeSession  *NativeSessionDetail   `json:"nativeSession,omitempty"`
	NextCursor     string                 `json:"nextCursor,omitempty"`
	Warnings       []string               `json:"warnings,omitempty"`
	ConfigOptions  []NativeConfigOption   `json:"configOptions,omitzero"`
	Catalog        *CatalogMetadata       `json:"catalog,omitempty"`
	HarnessKey     string                 `json:"harnessKey,omitempty"`
	Account        *NativeAccount         `json:"account,omitempty"`
}

type SessionOptions struct {
	AutoApprove      bool
	ResetAutoApprove bool
	ModelID          string
	ProjectID        string
	ConfigOptions    map[string]string
	SuppressReplay   bool
}

type autoApproveAdapter interface {
	SetAutoApprove(ctx context.Context, enabled bool) (resolved int, remaining int, err error)
}

type advancedAdapter interface {
	Configure(SessionOptions) error
	StartMessage(context.Context, string, string, []string) (<-chan error, error)
}

type catalogAdapter interface {
	Catalog(context.Context) (InspectionResult, error)
}

func emptyInspection(kind string) InspectionResult {
	return InspectionResult{Kind: kind, Models: []NativeModel{}, Tokens: []InputToken{}, NativeSessions: []NativeSessionSummary{}}
}

func decodeInspection(payload map[string]any) (InspectionRequest, error) {
	var request InspectionRequest
	raw, err := json.Marshal(payload)
	if err != nil {
		return request, errors.New("invalid inspection payload")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&request); err != nil {
		return request, errors.New("invalid inspection payload fields or types")
	}
	if !safeID.MatchString(request.HarnessID) || request.ProjectID != "" && !safeID.MatchString(request.ProjectID) {
		return request, errors.New("invalid Harness or project identity")
	}
	if request.Kind != "catalog" && request.Kind != "native_sessions" && request.Kind != "native_session" && request.Kind != "account" {
		return request, errors.New("inspection kind must be catalog, native_sessions, native_session or account")
	}
	if request.Kind == "account" {
		for field := range payload {
			if field != "harnessId" && field != "cwd" && field != "kind" {
				return request, errors.New("account inspection accepts only harnessId, cwd and kind")
			}
		}
		if request.Cwd == "" {
			return request, errors.New("account inspection requires cwd")
		}
		return request, nil
	}
	_, hasRefresh := payload["forceRefresh"]
	_, hasModel := payload["modelId"]
	if request.SessionID != "" && !safeID.MatchString(request.SessionID) {
		return request, errors.New("invalid inspection session identity")
	}
	if request.Kind != "catalog" && (hasRefresh || hasModel || request.SessionID != "" || request.AllowColdProbe) {
		return request, errors.New("forceRefresh and modelId are only valid for catalog inspection")
	}
	if raw, exists := payload["forceRefresh"]; exists {
		if _, ok := raw.(bool); !ok {
			return request, errors.New("forceRefresh must be a boolean")
		}
	}
	if raw, exists := payload["modelId"]; exists {
		if _, ok := raw.(string); !ok {
			return request, errors.New("modelId must be a string")
		}
	}
	if err := validateModelID(request.ModelID); err != nil {
		return request, err
	}
	if request.Limit == 0 {
		request.Limit = 30
	}
	if request.Limit < 1 || request.Limit > 100 || len(request.Cursor) > 4096 || len(request.NativeSessionID) > 4096 || strings.ContainsRune(request.NativeSessionID, 0) {
		return request, errors.New("inspection pagination or native identity exceeds its limits")
	}
	if request.Kind == "native_session" && request.NativeSessionID == "" {
		return request, errors.New("native session identity is required")
	}
	return request, nil
}

func validateModelID(value string) error {
	if value != "" && !validConfigIdentity(value) {
		return errors.New("modelId must be a UTF-8 model identifier of at most 256 bytes")
	}
	return nil
}

func decodeSkillIDs(value any) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	raw, err := json.Marshal(value)
	var ids []string
	if err != nil || json.Unmarshal(raw, &ids) != nil || len(ids) > 32 {
		return nil, errors.New("skillIds must be an array of at most 32 catalog identities")
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if id == "" || len(id) > 256 || !utf8.ValidString(id) || seen[id] {
			return nil, errors.New("skillIds contains an invalid or repeated catalog identity")
		}
		seen[id] = true
	}
	return ids, nil
}

func tokenIdentity(kind, name, path string) string {
	digest := sha256.Sum256([]byte(kind + "\x00" + name + "\x00" + path))
	return kind + "_" + hex.EncodeToString(digest[:16])
}

func shortText(value string, limit int) string {
	if limit <= 0 {
		return ""
	}
	value = strings.ToValidUTF8(value, "�")
	value = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t' {
			return -1
		}
		return r
	}, value)
	if len(value) <= limit {
		return value
	}
	ellipsis := "…"
	// Very small protocol fields keep a valid prefix without an ellipsis that
	// cannot fit. A code point which exceeds the whole budget is omitted.
	if limit < len(ellipsis) {
		ellipsis = ""
	}
	value = value[:limit-len(ellipsis)]
	for !utf8.ValidString(value) && len(value) > 0 {
		value = value[:len(value)-1]
	}
	return value + ellipsis
}

func unsupportedRPC(err error) bool {
	if err == nil {
		return false
	}
	value := strings.ToLower(err.Error())
	return strings.Contains(value, "-32601") || strings.Contains(value, "method not found") || strings.Contains(value, "unknown method") || strings.Contains(value, "unsupported method") || strings.Contains(value, "unknown command")
}

func validateNativeDirectory(scope, directory string, exact bool) (string, error) {
	canonicalScope, err := canonicalDirectory(scope)
	if err != nil {
		return "", errors.New("project scope directory is no longer accessible")
	}
	resolved, err := AllowedDirectory([]string{canonicalScope}, directory)
	if err != nil || exact && !sameDirectory(canonicalScope, resolved) {
		return "", errors.New("native session directory is outside this project scope or no longer accessible")
	}
	return resolved, nil
}

func sameDirectory(left, right string) bool {
	relative, err := filepath.Rel(left, right)
	return err == nil && relative == "."
}

func scopedDirectory(roots []string, cwd, scope, project string) (string, error) {
	resolved, err := AllowedDirectory(roots, cwd)
	if err != nil {
		return "", err
	}
	if project == "" {
		if scope != "" {
			return "", errors.New("scopeCwd requires a project identity")
		}
		return resolved, nil
	}
	bound, err := AllowedDirectory(roots, scope)
	if err != nil || !sameDirectory(filepath.Clean(scope), bound) {
		return "", errors.New("project binding must use its canonical real directory rather than a symlink or junction alias")
	}
	if !sameDirectory(bound, resolved) {
		return "", errors.New("cwd must exactly match this project's bound machine directory")
	}
	return resolved, nil
}

func isAutoManagedWorkspacePath(roots []string, project, candidate string) bool {
	if project == "" || candidate == "" {
		return false
	}
	clean := filepath.Clean(candidate)
	for _, root := range roots {
		mRoot := filepath.Join(root, ".aib-workspaces", "projects", project)
		if sameDirectory(clean, mRoot) || sameDirectory(clean, filepath.Join(mRoot, "base")) {
			return true
		}
	}
	return false
}

func (r *Runtime) inspection(c Command) (InspectionResult, error) {
	request, err := decodeInspection(c.Payload)
	if err != nil {
		return InspectionResult{}, err
	}
	if request.ProjectID != "" && sameDirectory(filepath.Clean(request.Cwd), filepath.Clean(request.ScopeCwd)) && isAutoManagedWorkspacePath(r.cfg.Roots, request.ProjectID, request.Cwd) {
		if _, err := r.gitDirectory(request.Cwd); err != nil {
			return InspectionResult{}, err
		}
	}
	cwd, err := scopedDirectory(r.cfg.Roots, request.Cwd, request.ScopeCwd, request.ProjectID)
	if err != nil {
		return InspectionResult{}, err
	}
	profile, err := r.profile(request.HarnessID)
	if err != nil {
		return InspectionResult{}, err
	}
	profileHash := r.profileHash(profile.ID)
	if request.NativeSessionID != "" {
		if binding, ok := r.store.NativeBinding(profileHash, request.NativeSessionID); ok && binding.ProjectID != "" && binding.ProjectID != request.ProjectID {
			return InspectionResult{}, errors.New("native session belongs to another project")
		}
	}
	if request.Kind == "native_session" && profile.Protocol == "pi-rpc" {
		binding, ok := r.store.NativeBinding(profileHash, request.NativeSessionID)
		if !ok {
			return InspectionResult{}, errors.New("Pi history cannot be verified; only sessions previously owned by this Node can be previewed")
		}
		if _, err := validateNativeDirectory(cwd, binding.Cwd, request.ProjectID != ""); err != nil {
			return InspectionResult{}, err
		}
	}
	budget := 25 * time.Second
	if request.Kind == "catalog" {
		startup, err := profile.startupTimeout()
		if err != nil {
			return InspectionResult{}, err
		}
		budget = startup + 10*time.Second
	}
	ctx, cancel := context.WithTimeout(r.ctx, budget)
	defer cancel()
	r.mu.Lock()
	if r.inspectionCancels == nil {
		r.inspectionCancels = map[string]context.CancelFunc{}
	}
	r.inspectionCancels[c.ID] = cancel
	wasCanceled := r.canceledInspections[c.ID]
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.inspectionCancels, c.ID)
		delete(r.canceledInspections, c.ID)
		r.mu.Unlock()
	}()
	if wasCanceled {
		return InspectionResult{}, context.Canceled
	}
	if request.Kind == "catalog" {
		if request.SessionID != "" && !request.ForceRefresh {
			if result, ok := r.liveSessionCatalog(ctx, request, cwd); ok {
				return result, nil
			}
		}
		if request.AllowColdProbe && request.ModelID != "" {
			request.ForceRefresh = true
			return r.catalogInspection(ctx, profile, cwd, request)
		}
		result, err := r.catalogInspection(ctx, profile, cwd, request)
		if err == nil && request.AllowColdProbe && !request.ForceRefresh &&
			(result.Catalog == nil || result.Catalog.State != "ready") {
			request.ForceRefresh = true
			return r.catalogInspection(ctx, profile, cwd, request)
		}
		return result, err
	}
	result, err := inspectNative(ctx, profile, cwd, request)
	if err != nil {
		return result, err
	}
	filtered := result.NativeSessions[:0]
	for _, session := range result.NativeSessions {
		if binding, ok := r.store.NativeBinding(profileHash, session.ID); !ok || binding.ProjectID == "" || binding.ProjectID == request.ProjectID {
			filtered = append(filtered, session)
		}
	}
	result.NativeSessions = filtered
	return boundedInspection(result, nil)
}

func boundedInspection(result InspectionResult, err error) (InspectionResult, error) {
	if err != nil {
		return result, err
	}
	raw, err := json.Marshal(result)
	if err != nil || len(raw) > 96<<10 {
		if result.Kind == "catalog" {
			return InspectionResult{}, errors.New("native catalog exceeds the 96 KiB metadata boundary; no partial catalog returned")
		}
		return InspectionResult{}, errors.New("native inspection exceeds the bounded preview; request a smaller page")
	}
	return result, nil
}

func (r *Runtime) profileHash(id string) string {
	for _, profile := range r.cfg.Harnesses {
		if profile.ID == id {
			return profileFingerprint(profile)
		}
	}
	return ""
}

func (r *Runtime) verifyResume(profile HarnessConfig, fingerprint, cwd, projectID, nativeID string) error {
	if binding, ok := r.store.NativeBinding(fingerprint, nativeID); ok {
		if binding.ProjectID != "" && binding.ProjectID != projectID {
			return errors.New("native session belongs to another project")
		}
		if _, err := AllowedDirectory(r.cfg.Roots, binding.Cwd); err != nil {
			return err
		}
		if _, err := validateNativeDirectory(cwd, binding.Cwd, projectID != ""); err != nil {
			return err
		}
		if profile.Protocol != "codex-app-server" {
			return nil
		}
	}
	if profile.Protocol == "codex-app-server" {
		return nil
	} // Open always verifies public thread metadata.
	if profile.Protocol == "acp" {
		ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
		defer cancel()
		_, err := verifiedACPSession(ctx, profile, cwd, nativeID, projectID != "")
		return err
	}
	return errors.New("native session ownership cannot be verified; only sessions previously created by this Node can be resumed for this Harness")
}

func (r *Runtime) profile(id string) (HarnessConfig, error) {
	for _, profile := range r.cfg.Harnesses {
		if profile.ID == id {
			resolved, err := resolveExecutable(profile.Command, !r.cfg.DisableAutoDiscovery)
			if err != nil {
				return HarnessConfig{}, errors.New("configured Harness executable could not be found on this machine")
			}
			profile.Command = resolved
			return r.withAccountEnv(profile), nil
		}
	}
	return HarnessConfig{}, errors.New("Harness is not configured on this Node")
}

func inspectNative(ctx context.Context, profile HarnessConfig, cwd string, request InspectionRequest) (InspectionResult, error) {
	if request.Kind == "account" {
		if profile.Protocol != "codex-app-server" {
			result := emptyInspection("account")
			result.Warnings = []string{"This Harness does not expose read-only native account inspection through its public protocol."}
			return result, nil
		}
		return inspectCodexAccount(ctx, profile, cwd)
	}
	switch profile.Protocol {
	case "codex-app-server":
		return inspectCodex(ctx, profile, cwd, request)
	case "acp":
		return inspectACP(ctx, profile, cwd, request)
	case "pi-rpc":
		return inspectPi(ctx, profile, cwd, request)
	default:
		return InspectionResult{}, fmt.Errorf("unsupported Harness inspection protocol %q", profile.Protocol)
	}
}
