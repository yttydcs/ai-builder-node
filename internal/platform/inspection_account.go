package platform

import (
	"context"
	"errors"
	"math"
	"net/mail"
	"sort"
	"time"
	"unicode/utf8"
)

type NativeAccountQuota struct {
	ID            string  `json:"id"`
	Name          string  `json:"name,omitempty"`
	UsedPercent   float64 `json:"usedPercent"`
	WindowMinutes int     `json:"windowMinutes"`
	ResetsAt      string  `json:"resetsAt"`
}

// Only public identity and quota metadata cross the Node boundary.
type NativeAccount struct {
	Status      string               `json:"status"`
	AuthType    string               `json:"authType,omitempty"`
	Email       string               `json:"email,omitempty"`
	Plan        string               `json:"plan,omitempty"`
	QuotaStatus string               `json:"quotaStatus"`
	Quotas      []NativeAccountQuota `json:"quotas"`
	CheckedAt   string               `json:"checkedAt"`
}

const codexAccountUnavailable = "Codex account information is unavailable through the public App Server; check the installed CLI and native sign-in."
const codexQuotaUnavailable = "Codex subscription quota is unavailable through the public App Server; missing or invalid windows are not reported as zero usage."

func unavailableNativeAccount() *NativeAccount {
	return &NativeAccount{Status: "unavailable", QuotaStatus: "unavailable", Quotas: []NativeAccountQuota{}, CheckedAt: time.Now().UTC().Format(time.RFC3339Nano)}
}

func inspectCodexAccount(ctx context.Context, profile HarnessConfig, cwd string) (result InspectionResult, err error) {
	return inspectCodexAccountMode(ctx, profile, cwd, false)
}

func inspectCodexAccountMode(ctx context.Context, profile HarnessConfig, cwd string, background bool) (result InspectionResult, err error) {
	result = emptyInspection("account")
	result.Capabilities.Account = true
	result.Account = unavailableNativeAccount()
	wire, _, startErr := startInspectionWire(ctx, profile, cwd, false)
	if startErr != nil {
		result.Warnings = []string{codexAccountUnavailable}
		return result, nil
	}
	defer func() {
		if wire.Close() != nil {
			result.Warnings = appendOnce(result.Warnings, "The owned Codex account inspection process could not be confirmed closed.")
		}
	}()
	response, readErr := wire.Call(ctx, "account/read", map[string]any{"refreshToken": false})
	if readErr != nil {
		if unsupportedRPC(readErr) {
			result.Capabilities.Account = false
			result.Account = nil
			result.Warnings = []string{"This installed Codex App Server does not expose public account/read."}
		} else {
			result.Warnings = []string{codexAccountUnavailable}
		}
		return result, nil
	}
	account, chatGPT, parseErr := codexPublicAccount(response)
	if parseErr != nil {
		result.Warnings = []string{codexAccountUnavailable}
		return result, nil
	}
	result.Account = account
	if !chatGPT {
		return result, nil
	}
	response, readErr = wire.Call(ctx, "account/rateLimits/read", map[string]any{})
	if background && readErr != nil && !unsupportedRPC(readErr) {
		code, _ := nativeRejection(readErr)
		if code == "service_unavailable" || code == "server_error" || code == "timeout" || errors.Is(readErr, context.DeadlineExceeded) {
			return result, errQuotaTransient
		}
	}
	if readErr == nil {
		account.Quotas, readErr = codexPublicQuotas(response)
	}
	if readErr != nil || len(account.Quotas) == 0 {
		account.Quotas = []NativeAccountQuota{}
		account.QuotaStatus = "unavailable"
		result.Warnings = append(result.Warnings, codexQuotaUnavailable)
		return result, nil
	}
	account.QuotaStatus = "available"
	return result, nil
}

func codexPublicAccount(response map[string]any) (*NativeAccount, bool, error) {
	account := unavailableNativeAccount()
	requiresAuth, ok := response["requiresOpenaiAuth"].(bool)
	if !ok {
		return nil, false, errors.New("invalid public authentication requirement")
	}
	value, exists := response["account"]
	if !exists {
		return nil, false, errors.New("missing public account result")
	}
	if value == nil {
		account.Status = "signed_out"
		if !requiresAuth {
			account.Status = "not_required"
		}
		account.QuotaStatus = "not_applicable"
		return account, false, nil
	}
	identity, ok := value.(map[string]any)
	if !ok {
		return nil, false, errors.New("invalid public account identity")
	}
	switch stringValue(identity, "type") {
	case "apiKey":
		account.Status, account.AuthType, account.QuotaStatus = "authenticated", "apiKey", "not_applicable"
		return account, false, nil
	case "chatgpt":
		account.Status, account.AuthType = "authenticated", "chatgpt"
	default:
		return nil, false, errors.New("unsupported public account authentication type")
	}
	var err error
	if account.Email, err = publicAccountText(identity, "email", 254); err != nil {
		return nil, false, err
	}
	if account.Email != "" {
		address, parseErr := mail.ParseAddress(account.Email)
		if parseErr != nil || address.Address != account.Email || address.Name != "" {
			return nil, false, errors.New("invalid public account email")
		}
	}
	if account.Plan, err = publicAccountText(identity, "planType", 128); err != nil {
		return nil, false, err
	}
	return account, true, nil
}

func publicAccountText(value map[string]any, field string, maximum int) (string, error) {
	raw, exists := value[field]
	if !exists || raw == nil {
		return "", nil
	}
	text, ok := raw.(string)
	if !ok || !utf8.ValidString(text) || len(text) > maximum || text != "" && !validConfigIdentity(text) {
		return "", errors.New("invalid public account label")
	}
	return text, nil
}

func codexPublicQuotas(response map[string]any) ([]NativeAccountQuota, error) {
	buckets := map[string]any{}
	if multi, exists := response["rateLimitsByLimitId"]; exists {
		var ok bool
		buckets, ok = multi.(map[string]any)
		if !ok || len(buckets) > 32 {
			return nil, errors.New("invalid public quota buckets")
		}
	} else {
		legacy, ok := response["rateLimits"].(map[string]any)
		if !ok {
			return nil, errors.New("missing public quota buckets")
		}
		bucket, err := publicAccountText(legacy, "limitId", 246)
		if err != nil {
			return nil, err
		}
		if bucket == "" {
			bucket = "codex"
		}
		buckets[bucket] = legacy
	}
	keys := make([]string, 0, len(buckets))
	for key := range buckets {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	quotas := []NativeAccountQuota{}
	for _, bucket := range keys {
		if len(bucket) > 246 || !validConfigIdentity(bucket) {
			return nil, errors.New("invalid public quota bucket identity")
		}
		snapshot, ok := buckets[bucket].(map[string]any)
		if !ok {
			return nil, errors.New("invalid public quota bucket")
		}
		name, err := publicAccountText(snapshot, "limitName", 256)
		if err != nil {
			return nil, err
		}
		for _, window := range []string{"primary", "secondary"} {
			value := snapshot[window]
			if value == nil {
				continue
			}
			fields, ok := value.(map[string]any)
			if !ok {
				return nil, errors.New("invalid public quota window")
			}
			used, validUsed := fields["usedPercent"].(float64)
			minutes, validMinutes := fields["windowDurationMins"].(float64)
			reset, validReset := fields["resetsAt"].(float64)
			if !validUsed || math.IsNaN(used) || math.IsInf(used, 0) || used < 0 || used > 100 || !validMinutes || math.IsNaN(minutes) || math.IsInf(minutes, 0) || math.Trunc(minutes) != minutes || minutes < 1 || minutes > 525600 || !validReset || math.IsNaN(reset) || math.IsInf(reset, 0) || math.Trunc(reset) != reset || reset < -62167219200 || reset > 253402300799 {
				return nil, errors.New("invalid public quota measurements")
			}
			resetsAt := time.Unix(int64(reset), 0).UTC().Format(time.RFC3339Nano)
			if _, err := time.Parse(time.RFC3339Nano, resetsAt); err != nil {
				return nil, errors.New("invalid public quota reset timestamp")
			}
			quotas = append(quotas, NativeAccountQuota{ID: bucket + ":" + window, Name: name, UsedPercent: used, WindowMinutes: int(minutes), ResetsAt: resetsAt})
			if len(quotas) > 32 {
				return nil, errors.New("public quota windows exceed the metadata boundary")
			}
		}
	}
	return quotas, nil
}
