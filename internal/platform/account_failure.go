package platform

import (
	"errors"
	"regexp"
	"strings"
)

type AccountFailureInfo struct {
	Kind              string `json:"kind"`
	Code              string `json:"code,omitempty"`
	Message           string `json:"message"`
	TurnHadProgress   bool   `json:"turnHadProgress,omitempty"`
	RetryAfterSeconds int    `json:"retryAfterSeconds,omitempty"`
}

// Only command errors and protocol error events are classified. Tool output is
// deliberately never passed here.
var accountRPCFailureCode = regexp.MustCompile(`\b(?:(?:code|status)["']?\s*:\s*["']?|rpc(?:\s+error)?\s+)(401|429)(?:["']?(?:$|[\s,}:;\]\)]))`)

func classifyAccountFailure(err error, lastErrorEvent string, turnHadProgress bool) *AccountFailureInfo {
	if err == nil {
		return nil
	}
	message := err.Error()
	if lastErrorEvent != "" {
		message += "; " + lastErrorEvent
	}
	text := strings.ToLower(message)
	rules := []struct {
		kind    string
		phrases []string
	}{
		{"quota_exhausted", []string{"usage_limit_reached", "hit your usage limit", "usage limit", "insufficient_quota", "rate_limit_exceeded", "resource_exhausted", "quota exceeded", "quota_exceeded", "too many requests", "http 429", "status 429", "429 too many", "credit balance is too low", "billing_hard_limit", "plan limit", "monthly limit", "weekly limit", "daily limit"}},
		{"auth_required", []string{"unauthenticated", "unauthorized", "http 401", "status 401", "invalid_api_key", "incorrect api key", "authentication_error", "authentication required", "invalid_grant", "token has been expired or revoked", "login required", "not logged in", "please log in", "missing credentials", "no api key found", "re-authenticate"}},
	}
	for _, rule := range rules {
		for _, phrase := range rule.phrases {
			if strings.Contains(text, phrase) {
				return &AccountFailureInfo{Kind: rule.kind, Code: phrase, Message: shortText(message, 2048), TurnHadProgress: turnHadProgress}
			}
		}
	}
	if code := accountRPCFailureCode.FindStringSubmatch(text); code != nil {
		kind := "quota_exhausted"
		if code[1] == "401" {
			kind = "auth_required"
		}
		return &AccountFailureInfo{Kind: kind, Code: code[1], Message: shortText(message, 2048), TurnHadProgress: turnHadProgress}
	}
	if strings.Contains(text, "please run") && strings.Contains(text, "login") {
		return &AccountFailureInfo{Kind: "auth_required", Message: shortText(message, 2048), TurnHadProgress: turnHadProgress}
	}
	return nil
}

type accountTurnError struct {
	error
	info *AccountFailureInfo
}

func (e *accountTurnError) Unwrap() error { return e.error }
func (e *accountTurnError) Error() string { return e.info.Message }

func accountError(err error, last string, progress bool) error {
	var classified *accountTurnError
	if errors.As(err, &classified) {
		return err
	}
	if info := classifyAccountFailure(err, last, progress); info != nil {
		return &accountTurnError{err, info}
	}
	return err
}
