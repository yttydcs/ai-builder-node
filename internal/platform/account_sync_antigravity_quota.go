package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"time"
)

const (
	defaultAntigravityQuotaBaseURL = "https://daily-cloudcode-pa.googleapis.com"
	antigravityQuotaUserAgent      = "antigravity/hub/2.24.0"
	antigravityQuotaMaxRespBytes   = 2 << 20
)

var errQuotaTransient = errors.New("remote quota service is temporarily unavailable")

func transientQuotaStatus(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}

type antigravityQuotaResult struct {
	Plan     string
	Quotas   []NativeAccountQuota
	Warnings []string
}

type antigravityRawBucket struct {
	ModelID           string
	RemainingFraction float64
	HasRemaining      bool
	ResetTime         string
}

func antigravityTokenFields(raw string) (accessToken, refreshToken, expiry string) {
	trimmed := strings.TrimSpace(strings.TrimPrefix(raw, "\ufeff"))
	if !strings.HasPrefix(trimmed, "{") {
		return "", "", ""
	}
	obj, err := accountJSONObject([]byte(trimmed))
	if err != nil {
		return "", "", ""
	}
	tok, err := accountJSONObject(obj["token"])
	if err != nil {
		return accountString(obj, "access_token"), accountString(obj, "refresh_token"), accountString(obj, "expiry")
	}
	return accountString(tok, "access_token"), accountString(tok, "refresh_token"), accountString(tok, "expiry")
}

func antigravityTokenExpired(expiry string, now time.Time) bool {
	if strings.TrimSpace(expiry) == "" {
		return false
	}
	parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(expiry))
	if err != nil {
		return false
	}
	return !parsed.After(now.Add(30 * time.Second))
}

func (s *AccountSync) antigravityQuotaEndpoint() string {
	if s.antigravityQuotaBaseURL != "" {
		return strings.TrimRight(s.antigravityQuotaBaseURL, "/")
	}
	if s.getenv("AI_BUILDER_DISABLE_OS_KEYRING") == "1" || s.getenv("AI_BUILDER_DISABLE_ANTIGRAVITY_QUOTA") == "1" {
		return ""
	}
	return defaultAntigravityQuotaBaseURL
}

func (s *AccountSync) antigravityHTTPClient() *http.Client {
	if s.antigravityQuotaHTTP != nil {
		return s.antigravityQuotaHTTP
	}
	return &http.Client{Timeout: 10 * time.Second}
}

func refreshAntigravityTokenViaCLI(ctx context.Context, profile HarnessConfig) bool {
	if strings.TrimSpace(profile.Command) == "" {
		return false
	}
	executable, err := resolveExecutable(profile.Command, true)
	if err != nil {
		return false
	}
	runCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, executable, "models")
	cmd.Env = nonPlatformHostEnv()
	if headlessAntigravityForceFileStorage() {
		cmd.Env = append(cmd.Env, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1")
	}
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	return cmd.Run() == nil
}

func (s *AccountSync) postAntigravityAPI(ctx context.Context, url, accessToken string, payload any) (int, []byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, errors.New("cannot encode Antigravity quota request")
	}
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, errors.New("invalid Antigravity quota endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", antigravityQuotaUserAgent)
	resp, err := s.antigravityHTTPClient().Do(req)
	if err != nil {
		return 0, nil, errQuotaTransient
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, antigravityQuotaMaxRespBytes+1))
	if err != nil || len(raw) > antigravityQuotaMaxRespBytes {
		return resp.StatusCode, nil, errors.New("Antigravity quota response is unreadable")
	}
	return resp.StatusCode, raw, nil
}

func parseAntigravityLoadCodeAssist(raw []byte) (plan, project string) {
	var resp struct {
		CurrentTier struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"currentTier"`
		PaidTier struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"paidTier"`
		Project json.RawMessage `json:"cloudaicompanionProject"`
	}
	if json.Unmarshal(raw, &resp) != nil {
		return "", ""
	}
	if name := strings.TrimSpace(resp.PaidTier.Name); name != "" {
		plan = shortText(name, 128)
	} else if name := strings.TrimSpace(resp.CurrentTier.Name); name != "" {
		plan = shortText(name, 128)
	}
	var projectStr string
	if json.Unmarshal(resp.Project, &projectStr) == nil {
		project = strings.TrimSpace(projectStr)
	} else {
		var projectObj struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(resp.Project, &projectObj) == nil {
			project = strings.TrimSpace(projectObj.ID)
		}
	}
	return plan, project
}

func normalizeAntigravityGroupName(groupName, bucketID string) string {
	lowerGroup := strings.ToLower(strings.TrimSpace(groupName))
	lowerID := strings.ToLower(strings.TrimSpace(bucketID))
	switch {
	case strings.Contains(lowerID, "gemini") || strings.Contains(lowerGroup, "gemini"):
		if strings.Contains(lowerID, "flash") || strings.Contains(lowerGroup, "flash") {
			return "Gemini Flash"
		}
		if strings.Contains(lowerID, "pro") || strings.Contains(lowerGroup, "pro") {
			return "Gemini Pro"
		}
		return "Gemini"
	case strings.HasPrefix(lowerID, "3p") || strings.Contains(lowerGroup, "claude") || strings.Contains(lowerGroup, "gpt"):
		return "Claude / GPT"
	default:
		if strings.TrimSpace(groupName) != "" {
			return shortText(strings.TrimSpace(groupName), 128)
		}
		return "Antigravity"
	}
}

func antigravitySummaryWindowMinutes(window, bucketID string, resetTime time.Time, hasReset bool, now time.Time) int {
	w := strings.ToLower(strings.TrimSpace(window))
	id := strings.ToLower(strings.TrimSpace(bucketID))
	switch {
	case w == "5h" || w == "session" || strings.Contains(w, "5") || strings.HasSuffix(id, "-5h"):
		return 300
	case w == "daily" || w == "1d" || w == "24h" || strings.HasSuffix(id, "-daily"):
		return 1440
	case w == "weekly" || w == "7d" || strings.Contains(w, "week") || strings.HasSuffix(id, "-weekly"):
		return 10080
	case hasReset:
		return inferAntigravityWindowMinutes(resetTime, now)
	default:
		return 300
	}
}

func antigravitySummaryOrder(bucketID, groupName string, windowMinutes int) int {
	lowerID := strings.ToLower(bucketID)
	lowerGroup := strings.ToLower(groupName)
	groupRank := 30
	switch {
	case strings.Contains(lowerID, "gemini") || strings.Contains(lowerGroup, "gemini"):
		groupRank = 10
	case strings.HasPrefix(lowerID, "3p") || strings.Contains(lowerGroup, "claude") || strings.Contains(lowerGroup, "gpt"):
		groupRank = 20
	}
	windowRank := 1
	if windowMinutes >= 10080 {
		windowRank = 2
	} else if windowMinutes >= 1440 {
		windowRank = 1
	} else {
		windowRank = 0
	}
	return groupRank + windowRank
}

// parseAntigravityRetrieveUserQuotaSummary parses v1internal:retrieveUserQuotaSummary
// which returns grouped multi-window buckets (Gemini 5h + Weekly, Claude/GPT 5h + Weekly).
func parseAntigravityRetrieveUserQuotaSummary(raw []byte, now time.Time) []NativeAccountQuota {
	var resp struct {
		Groups []struct {
			ID          string `json:"id"`
			DisplayName string `json:"displayName"`
			Buckets     []struct {
				BucketID          string   `json:"bucketId"`
				ID                string   `json:"id"`
				DisplayName       string   `json:"displayName"`
				Window            string   `json:"window"`
				RemainingFraction *float64 `json:"remainingFraction"`
				ResetTime         string   `json:"resetTime"`
			} `json:"buckets"`
		} `json:"groups"`
	}
	if json.Unmarshal(raw, &resp) != nil || len(resp.Groups) == 0 {
		return nil
	}
	type rankedQuota struct {
		order int
		quota NativeAccountQuota
	}
	var ranked []rankedQuota
	seen := map[string]bool{}
	for gi, g := range resp.Groups {
		for bi, b := range g.Buckets {
			if b.RemainingFraction == nil {
				continue
			}
			bid := strings.TrimSpace(b.BucketID)
			if bid == "" {
				bid = strings.TrimSpace(b.ID)
			}
			if bid == "" {
				bid = strings.ToLower(strings.TrimSpace(b.Window))
			}
			if bid == "" {
				bid = "bucket"
			}
			id := "antigravity:" + bid
			if seen[id] {
				id = id + "-" + string(rune('0'+gi)) + "-" + string(rune('0'+bi))
			}
			seen[id] = true

			var parsedReset time.Time
			hasReset := false
			if rt := strings.TrimSpace(b.ResetTime); rt != "" {
				if parsed, err := time.Parse(time.RFC3339Nano, rt); err == nil {
					parsedReset = parsed.UTC()
					hasReset = true
				}
			}
			windowMinutes := antigravitySummaryWindowMinutes(b.Window, bid, parsedReset, hasReset, now)
			resetsAt := ""
			if hasReset {
				resetsAt = parsedReset.Format(time.RFC3339)
			} else {
				resetsAt = now.UTC().Add(time.Duration(windowMinutes) * time.Minute).Format(time.RFC3339)
			}
			name := normalizeAntigravityGroupName(g.DisplayName, bid)
			ranked = append(ranked, rankedQuota{
				order: antigravitySummaryOrder(bid, g.DisplayName, windowMinutes),
				quota: NativeAccountQuota{
					ID:            id,
					Name:          name,
					UsedPercent:   clampAntigravityUsedPercent(*b.RemainingFraction),
					WindowMinutes: windowMinutes,
					ResetsAt:      resetsAt,
				},
			})
		}
	}
	if len(ranked) == 0 {
		return nil
	}
	sort.SliceStable(ranked, func(i, j int) bool { return ranked[i].order < ranked[j].order })
	out := make([]NativeAccountQuota, 0, len(ranked))
	for _, item := range ranked {
		out = append(out, item.quota)
	}
	return out
}

func parseAntigravityRetrieveUserQuota(raw []byte) []antigravityRawBucket {
	var resp struct {
		Buckets []struct {
			ModelID           string   `json:"modelId"`
			RemainingFraction *float64 `json:"remainingFraction"`
			ResetTime         string   `json:"resetTime"`
		} `json:"buckets"`
	}
	if json.Unmarshal(raw, &resp) != nil {
		return nil
	}
	out := make([]antigravityRawBucket, 0, len(resp.Buckets))
	for _, b := range resp.Buckets {
		if b.RemainingFraction == nil {
			continue
		}
		out = append(out, antigravityRawBucket{
			ModelID:           strings.TrimSpace(b.ModelID),
			RemainingFraction: *b.RemainingFraction,
			HasRemaining:      true,
			ResetTime:         strings.TrimSpace(b.ResetTime),
		})
	}
	return out
}

func parseAntigravityFetchAvailableModels(raw []byte) []antigravityRawBucket {
	var resp struct {
		Models map[string]struct {
			IsInternal bool `json:"isInternal"`
			QuotaInfo  *struct {
				RemainingFraction *float64 `json:"remainingFraction"`
				ResetTime         string   `json:"resetTime"`
			} `json:"quotaInfo"`
		} `json:"models"`
	}
	if json.Unmarshal(raw, &resp) != nil {
		return nil
	}
	keys := make([]string, 0, len(resp.Models))
	for k := range resp.Models {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]antigravityRawBucket, 0, len(keys))
	for _, k := range keys {
		m := resp.Models[k]
		if m.IsInternal || m.QuotaInfo == nil || m.QuotaInfo.RemainingFraction == nil {
			continue
		}
		out = append(out, antigravityRawBucket{
			ModelID:           strings.TrimSpace(k),
			RemainingFraction: *m.QuotaInfo.RemainingFraction,
			HasRemaining:      true,
			ResetTime:         strings.TrimSpace(m.QuotaInfo.ResetTime),
		})
	}
	return out
}

func antigravityModelFamily(modelID string) string {
	lower := strings.ToLower(strings.TrimSpace(modelID))
	if lower == "" || strings.HasPrefix(lower, "tab_") || strings.HasPrefix(lower, "chat_") {
		return ""
	}
	switch {
	case strings.Contains(lower, "claude"):
		return "claude"
	case strings.Contains(lower, "gpt"):
		return "gpt"
	case strings.Contains(lower, "gemini"):
		if strings.Contains(lower, "pro") || strings.Contains(lower, "neon") || strings.Contains(lower, "carbon") || strings.Contains(lower, "ultra") || strings.Contains(lower, "orchestrator") {
			return "gemini-pro"
		}
		return "gemini-flash"
	default:
		return "other"
	}
}

func inferAntigravityWindowMinutes(resetTime time.Time, now time.Time) int {
	delta := resetTime.Sub(now)
	switch {
	case delta <= 6*time.Hour:
		return 300
	case delta <= 26*time.Hour:
		return 1440
	default:
		return 10080
	}
}

func clampAntigravityUsedPercent(remaining float64) float64 {
	if math.IsNaN(remaining) || math.IsInf(remaining, 0) {
		return 0
	}
	if remaining < 0 {
		remaining = 0
	} else if remaining > 1 {
		remaining = 1
	}
	used := math.Round((1-remaining)*1000) / 10
	if used <= 0 {
		return 0
	}
	if used >= 100 {
		return 100
	}
	return used
}

func aggregateAntigravityQuotas(buckets []antigravityRawBucket, now time.Time) []NativeAccountQuota {
	type pool struct {
		family      string
		usedPercent float64
		resetsAt    time.Time
		resetsRaw   string
		count       int
	}
	byFamily := map[string]*pool{}
	for _, b := range buckets {
		if !b.HasRemaining || b.ResetTime == "" {
			continue
		}
		family := antigravityModelFamily(b.ModelID)
		if family == "" {
			continue
		}
		parsedReset, err := time.Parse(time.RFC3339Nano, b.ResetTime)
		if err != nil {
			continue
		}
		used := clampAntigravityUsedPercent(b.RemainingFraction)
		existing := byFamily[family]
		if existing == nil {
			byFamily[family] = &pool{
				family:      family,
				usedPercent: used,
				resetsAt:    parsedReset.UTC(),
				resetsRaw:   parsedReset.UTC().Format(time.RFC3339),
				count:       1,
			}
			continue
		}
		existing.count++
		if used > existing.usedPercent || (used == existing.usedPercent && parsedReset.Before(existing.resetsAt)) {
			existing.usedPercent = used
			existing.resetsAt = parsedReset.UTC()
			existing.resetsRaw = parsedReset.UTC().Format(time.RFC3339)
		}
	}
	if len(byFamily) == 0 {
		return nil
	}

	samePool := func(a, b *pool) bool {
		if a == nil || b == nil {
			return false
		}
		if math.Abs(a.usedPercent-b.usedPercent) > 0.15 {
			return false
		}
		diff := a.resetsAt.Sub(b.resetsAt)
		if diff < 0 {
			diff = -diff
		}
		return diff <= 2*time.Minute
	}

	type outputItem struct {
		order int
		id    string
		name  string
		p     *pool
	}
	var items []outputItem

	gPro, gFlash := byFamily["gemini-pro"], byFamily["gemini-flash"]
	switch {
	case gPro != nil && gFlash != nil && samePool(gPro, gFlash):
		items = append(items, outputItem{order: 1, id: "antigravity:gemini", name: "Gemini", p: gPro})
	case gPro != nil && gFlash != nil:
		items = append(items,
			outputItem{order: 1, id: "antigravity:gemini-pro", name: "Gemini Pro", p: gPro},
			outputItem{order: 2, id: "antigravity:gemini-flash", name: "Gemini Flash", p: gFlash},
		)
	case gPro != nil:
		items = append(items, outputItem{order: 1, id: "antigravity:gemini", name: "Gemini", p: gPro})
	case gFlash != nil:
		items = append(items, outputItem{order: 1, id: "antigravity:gemini", name: "Gemini", p: gFlash})
	}

	claude, gpt := byFamily["claude"], byFamily["gpt"]
	switch {
	case claude != nil && gpt != nil && samePool(claude, gpt):
		items = append(items, outputItem{order: 3, id: "antigravity:claude", name: "Claude / GPT", p: claude})
	case claude != nil && gpt != nil:
		items = append(items,
			outputItem{order: 3, id: "antigravity:claude", name: "Claude", p: claude},
			outputItem{order: 4, id: "antigravity:gpt", name: "GPT", p: gpt},
		)
	case claude != nil:
		items = append(items, outputItem{order: 3, id: "antigravity:claude", name: "Claude", p: claude})
	case gpt != nil:
		items = append(items, outputItem{order: 4, id: "antigravity:gpt", name: "GPT", p: gpt})
	}

	if other := byFamily["other"]; other != nil {
		items = append(items, outputItem{order: 5, id: "antigravity:other", name: "其他模型", p: other})
	}

	sort.Slice(items, func(i, j int) bool { return items[i].order < items[j].order })
	quotas := make([]NativeAccountQuota, 0, len(items))
	for _, item := range items {
		quotas = append(quotas, NativeAccountQuota{
			ID:            item.id,
			Name:          item.name,
			UsedPercent:   item.p.usedPercent,
			WindowMinutes: inferAntigravityWindowMinutes(item.p.resetsAt, now),
			ResetsAt:      item.p.resetsRaw,
		})
	}
	return quotas
}

func (s *AccountSync) inspectAntigravityQuota(ctx context.Context, profile HarnessConfig, paths accountSyncPaths, mode string, tokenJSON string) (antigravityQuotaResult, error) {
	return s.queryAntigravityQuota(ctx, profile, paths, mode, tokenJSON, true)
}

func (s *AccountSync) queryAntigravityQuota(ctx context.Context, profile HarnessConfig, paths accountSyncPaths, mode, tokenJSON string, allowCLIRefresh bool) (antigravityQuotaResult, error) {
	baseURL := s.antigravityQuotaEndpoint()
	if baseURL == "" {
		return antigravityQuotaResult{}, nil
	}
	accessToken, refreshToken, expiry := antigravityTokenFields(tokenJSON)
	refreshed := false
	isRealEndpoint := s.antigravityQuotaBaseURL == ""
	tryRefresh := func() bool {
		if !allowCLIRefresh || refreshed || !isRealEndpoint || refreshToken == "" || os.Getenv("AI_BUILDER_DISABLE_OS_KEYRING") == "1" {
			return false
		}
		refreshed = true
		if !refreshAntigravityTokenViaCLI(ctx, profile) {
			return false
		}
		if mode == "keyring" && s.keyring != nil && s.keyring.Available() {
			if raw, exists, err := s.keyring.Get(antigravityKeyringService, antigravityKeyringUser); err == nil && exists {
				if nextAccess, _, _ := antigravityTokenFields(raw); nextAccess != "" {
					accessToken = nextAccess
					return true
				}
			}
		}
		for _, candidate := range []string{paths.Auth, paths.StandaloneAuth} {
			if candidate == "" {
				continue
			}
			if raw, exists, err := accountRead(candidate, false, accountPayloadMaxBytes); err == nil && exists {
				if nextAccess, _, _ := antigravityTokenFields(string(raw)); nextAccess != "" {
					accessToken = nextAccess
					return true
				}
			}
		}
		return false
	}

	if accessToken == "" || antigravityTokenExpired(expiry, s.now()) {
		tryRefresh()
	}
	if accessToken == "" {
		return antigravityQuotaResult{}, errors.New("当前凭据缺少可用 access_token，请先在本机运行一次 agy 后再刷新额度。")
	}

	loadBody := map[string]any{"metadata": map[string]string{"ideType": "ANTIGRAVITY"}}
	status, raw, err := s.postAntigravityAPI(ctx, baseURL+"/v1internal:loadCodeAssist", accessToken, loadBody)
	if err != nil {
		return antigravityQuotaResult{}, err
	}
	if status == http.StatusUnauthorized && tryRefresh() {
		status, raw, err = s.postAntigravityAPI(ctx, baseURL+"/v1internal:loadCodeAssist", accessToken, loadBody)
		if err != nil {
			return antigravityQuotaResult{}, err
		}
	}
	if status != http.StatusOK {
		if transientQuotaStatus(status) {
			return antigravityQuotaResult{}, errQuotaTransient
		}
		return antigravityQuotaResult{}, errors.New("Antigravity 额度接口鉴权或请求失败，请确认本机 agy 登录有效。")
	}
	plan, project := parseAntigravityLoadCodeAssist(raw)

	quotaBody := map[string]any{}
	if project != "" {
		quotaBody["project"] = project
	}
	now := s.now().UTC()
	var quotas []NativeAccountQuota
	var transient bool
	observeFailure := func(status int, err error) {
		transient = transient || transientQuotaStatus(status) || errors.Is(err, errQuotaTransient)
	}
	if sStatus, sRaw, sErr := s.postAntigravityAPI(ctx, baseURL+"/v1internal:retrieveUserQuotaSummary", accessToken, quotaBody); sErr == nil && sStatus == http.StatusOK {
		quotas = parseAntigravityRetrieveUserQuotaSummary(sRaw, now)
	} else {
		observeFailure(sStatus, sErr)
	}
	if len(quotas) == 0 {
		var buckets []antigravityRawBucket
		if qStatus, qRaw, qErr := s.postAntigravityAPI(ctx, baseURL+"/v1internal:retrieveUserQuota", accessToken, quotaBody); qErr == nil && qStatus == http.StatusOK {
			buckets = parseAntigravityRetrieveUserQuota(qRaw)
		} else {
			observeFailure(qStatus, qErr)
		}
		if len(buckets) == 0 {
			if mStatus, mRaw, mErr := s.postAntigravityAPI(ctx, baseURL+"/v1internal:fetchAvailableModels", accessToken, quotaBody); mErr == nil && mStatus == http.StatusOK {
				buckets = parseAntigravityFetchAvailableModels(mRaw)
			} else {
				observeFailure(mStatus, mErr)
			}
		}
		quotas = aggregateAntigravityQuotas(buckets, now)
	}
	if len(quotas) == 0 && transient && !allowCLIRefresh {
		return antigravityQuotaResult{}, errQuotaTransient
	}
	return antigravityQuotaResult{
		Plan:   plan,
		Quotas: quotas,
	}, nil
}
