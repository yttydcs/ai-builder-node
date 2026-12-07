package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type catalogObservationFixture struct {
	mu       sync.Mutex
	observed []Event
}

func (f *catalogObservationFixture) RoundTrip(r *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(r.URL.Path, "/catalog-observed") {
		return nil, errors.New("unexpected test observation request")
	}
	var event Event
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.observed = append(f.observed, event)
	f.mu.Unlock()
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{\"ok\":true}"))}, nil
}

func catalogRuntime(t *testing.T, profile HarnessConfig) *Runtime {
	t.Helper()
	cfg := Config{ControllerURL: "https://controller.example.test", Name: "Catalog fixture", Roots: []string{t.TempDir()}, Capacity: 2, Harnesses: []HarnessConfig{profile}, DisableAutoDiscovery: true}
	r, err := NewRuntime(cfg, filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err = r.store.Enroll("node-fixture", randomID()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.ctx = ctx
	r.client.http.Transport = &catalogObservationFixture{}
	t.Cleanup(func() { cancel(); r.shutdown(); r.wg.Wait(); _ = r.store.Close() })
	return r
}

func TestCatalogArchitectureOpenAndModelFallback(t *testing.T) {
	cases := []struct{ protocol, peer, model, option, value string }{
		{"acp", "acp-fallback", "small", "thought_level", "off"},
		{"codex-app-server", "codex-turn", "m0", "reasoning_effort", "native-deep"},
		{"pi-rpc", "pi", "fixture/small", "thinking_level", "off"},
	}
	for _, tc := range cases {
		t.Run(tc.protocol, func(t *testing.T) {
			profile := nativeCatalogProfile(t, tc.protocol, tc.peer)
			r := catalogRuntime(t, profile)
			command := Command{ID: "open-fixture", MachineID: "node-fixture", SessionID: "session-fixture", Type: "open", Payload: map[string]any{
				"harnessId": profile.ID, "cwd": r.cfg.Roots[0], "modelId": "no-entitlement", "configOptions": map[string]string{tc.option: "unsupported"},
			}}
			confirmed := NativeConfigResult{}
			if err := r.openWithConfig(command, &confirmed); err != nil {
				t.Fatal(err)
			}
			if confirmed.State != "confirmed" || confirmed.ModelID != tc.model || confirmed.ConfigOptions[tc.option] != tc.value {
				t.Fatal(confirmed)
			}
			r.wg.Wait()
			events := catalogFixtureEvents(t, r)
			if events["notice"] != 1 || events["catalog_observed"] != 1 {
				t.Fatal(events)
			}
			if tc.protocol != "acp" {
				return
			}

			result, err := r.inspection(Command{ID: "inspect-fixture", Payload: map[string]any{"harnessId": profile.ID, "cwd": r.cfg.Roots[0], "kind": "catalog", "sessionId": command.SessionID}})
			if err != nil || result.Catalog == nil || result.Catalog.State != "ready" || result.DefaultModelID != "small" {
				t.Fatal(result.Catalog, err)
			}
			prompt := Command{ID: "message-fixture", SessionID: command.SessionID, Payload: map[string]any{"text": "Example", "modelId": "reasoning", "configOptions": map[string]string{"thought_level": "unsupported"}}}
			confirmed = NativeConfigResult{}
			future, err := r.beginPromptWithConfig(prompt, &confirmed)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case err = <-future:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("fixture prompt did not finish")
			}
			if confirmed.ModelID != "reasoning" || confirmed.State != "confirmed" || confirmed.ConfigOptions["thought_level"] != "deep" {
				t.Fatal(confirmed)
			}
			r.wg.Wait()
			events = catalogFixtureEvents(t, r)
			if events["notice"] != 2 || events["catalog_observed"] != 2 {
				t.Fatal("observation failed to deduplicate the ACP updates", events)
			}
		})
	}
}

func TestCatalogArchitectureIncompatibleEffortPreservesModel(t *testing.T) {
	cases := []struct{ protocol, peer, model, option, value string }{
		{"codex-app-server", "codex-turn", "m123", "reasoning_effort", "native-deep"},
		{"pi-rpc", "pi", "fixture/reasoning", "thinking_level", "deep"},
	}
	for _, tc := range cases {
		t.Run(tc.protocol, func(t *testing.T) {
			profile := nativeCatalogProfile(t, tc.protocol, tc.peer)
			r := catalogRuntime(t, profile)
			command := Command{ID: "open-fixture", MachineID: "node-fixture", SessionID: "session-fixture", Type: "open", Payload: map[string]any{
				"harnessId": profile.ID, "cwd": r.cfg.Roots[0], "modelId": tc.model, "configOptions": map[string]string{tc.option: "unsupported"},
			}}
			var confirmed NativeConfigResult
			if err := r.openWithConfig(command, &confirmed); err != nil {
				t.Fatal(err)
			}
			if confirmed.State != "confirmed" || confirmed.ModelID != tc.model || confirmed.ConfigOptions[tc.option] != tc.value {
				t.Fatal(confirmed)
			}
			r.wg.Wait()
			events := catalogFixtureEvents(t, r)
			if events["notice"] != 1 || events["catalog_observed"] != 1 {
				t.Fatal(events)
			}
		})
	}
}

func catalogFixtureEvents(t *testing.T, r *Runtime) map[string]int {
	t.Helper()
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	result := map[string]int{}
	if sink, ok := r.client.http.Transport.(*catalogObservationFixture); ok {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		for _, event := range sink.observed {
			if event.Data["tokens"] != nil || event.Data["defaultModelId"] == "" || event.Data["openId"] == "" {
				t.Fatal("invalid optional observation", event.Data)
			}
			result[event.Type]++
		}
	}
	for _, item := range r.store.data.Outbox {
		if !strings.HasSuffix(item.Path, "/events") {
			continue
		}
		var batch struct{ Events []Event }
		if err := json.Unmarshal(item.Body, &batch); err != nil {
			t.Fatal(err)
		}
		for _, event := range batch.Events {
			result[event.Type]++
			if event.Type == "catalog_observed" && (event.Data["tokens"] != nil || event.Data["defaultModelId"] == "") {
				t.Fatal("invalid shared catalog event", event.Data)
			}
		}
	}
	return result
}

func TestCatalogArchitectureClassification(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{
		{context.DeadlineExceeded, "timeout"}, {errors.New("RPC status 401"), "auth_required"},
		{errors.New(`ACP session/new failed: Harness RPC error: {"code":-32000,"message":"Authentication required"}`), "auth_required"},
		{errors.New("Method not found"), "unsupported"}, {unavailableModel("model omitted"), "model_unavailable"},
		{errors.New("quota exceeded: model_unavailable"), "startup_failed"}, {errors.New("malformed response"), "startup_failed"},
	} {
		if got := catalogFailure(InspectionResult{}, false, "", "", tc.err); got.Catalog.ErrorCode != tc.code || got.Catalog.Activity != "failed" {
			t.Fatal(tc.err, got.Catalog)
		}
	}
}

func TestAntigravityOAuthNormalizationDefaultsConsumerAuthMethod(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		wantAuth string
	}{
		{"cockpit_short", `{"email":"alice@example.test","refresh_token":"1//short-refresh"}`, "consumer"},
		{"full_missing_method", `{"id_token_email":"alice@example.test","token":{"refresh_token":"1//full-refresh","token_type":"Bearer"}}`, "consumer"},
		{"bare_refresh", "1//bare-refresh", "consumer"},
		{"explicit_method_preserved", `{"auth_method":"oauth-business","id_token_email":"alice@example.test","token":{"refresh_token":"1//biz-refresh","token_type":"Bearer"}}`, "oauth-business"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			normalized := normalizeAntigravityOAuthToken(tc.input)
			_, method, _ := antigravityTokenMeta(normalized)
			if method != tc.wantAuth {
				t.Fatalf("got auth_method=%q want %q in %s", method, tc.wantAuth, normalized)
			}
			_, refresh, _ := antigravityTokenFields(normalized)
			if refresh == "" {
				t.Fatalf("missing refresh_token in %s", normalized)
			}
		})
	}
	r := catalogRuntime(t, nativeCatalogProfile(t, "acp", "acp"))
	if !boolValue(r.machinePayload(), "catalogProbe") {
		t.Fatal("machinePayload did not advertise catalogProbe capability")
	}
}

type catalogHTTPTransport func(*http.Request) (*http.Response, error)

func (f catalogHTTPTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCatalogArchitecturePushReportsQuotaOutsideFIFOAfterACK(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusBadRequest, http.StatusInsufficientStorage} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			testAccountQuotaReport(t, status)
		})
	}
}

func testAccountQuotaReport(t *testing.T, quotaStatus int) {
	fixture := newAccountSyncFixture(t)
	profile := nativeCatalogProfile(t, "acp", "acp")
	profile.ID = "antigravity"
	r := catalogRuntime(t, profile)
	r.accounts = fixture.engine
	now := time.Now().UTC()
	tokenJSON, _ := json.Marshal(map[string]any{"token": map[string]string{"access_token": randomID(), "refresh_token": randomID(), "expiry": now.Add(time.Hour).Format(time.RFC3339Nano)}, "id_token_email": "quota@example.test"})
	payload := AccountPayloadEnvelope{Version: 1, Vendor: "antigravity", Format: "antigravity_oauth_token_v1", AuthKind: "oauth_session", Token: string(tokenJSON)}
	fixture.engine.inspectAntigravity = fixture.engine.inspectAntigravityQuota
	fixture.engine.antigravityQuotaBaseURL = "https://quota.example.test"
	quotaStarted, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	defer finish()
	response := func(body string) *http.Response {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{"Content-Type": []string{"application/json"}}}
	}
	loadCalls := 0
	fixture.engine.antigravityQuotaHTTP = &http.Client{Transport: catalogHTTPTransport(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "loadCodeAssist") {
			loadCalls++
			if loadCalls == 1 {
				retry := response("{}")
				retry.StatusCode = 503
				return retry, nil
			}
			close(quotaStarted)
			select {
			case <-req.Context().Done():
				return nil, req.Context().Err()
			case <-release:
			}
			return response("{\"currentTier\":{\"name\":\"Fixture Plan\"}}"), nil
		}
		return response("{\"groups\":[{\"displayName\":\"Example\",\"buckets\":[{\"bucketId\":\"fixture-window\",\"window\":\"weekly\",\"remainingFraction\":0.75}]}]}"), nil
	})}
	const account, op = "account-fixture", "push-fixture"
	reports := make(chan accountQuotaReport, 1)
	deliveries := make(chan string, 4)
	r.client.http.Transport = catalogHTTPTransport(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/payload"):
			raw, _ := json.Marshal(map[string]any{"payload": payload, "accountId": account, "accountVersion": 1})
			return response(string(raw)), nil
		case req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/account-quota"):
			var report accountQuotaReport
			if err := json.NewDecoder(req.Body).Decode(&report); err != nil {
				return nil, err
			}
			reports <- report
			res := response(`{"ok":true}`)
			res.StatusCode = quotaStatus
			return res, nil
		case req.Method == http.MethodPost:
			deliveries <- req.URL.Path
			return response(`{"ok":true}`), nil
		default:
			return nil, errors.New("unexpected controller request")
		}
	})
	c := Command{ID: op, MachineID: "node-fixture", Type: "account_sync", Payload: map[string]any{"operationId": op, "action": "push", "harnessId": profile.ID, "accountId": account, "accountVersion": 1}}
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	select {
	case <-quotaStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("background quota fetch did not start")
	}
	first, ok := r.store.First()
	if !ok || !strings.HasSuffix(first.Path, "/result") || !strings.Contains(string(first.Body), "\"ok\":true") {
		t.Fatal("push ACK did not precede quota fetch")
	}
	lockReleased := make(chan error, 1)
	go func() { _, err := fixture.engine.ManagedEnv(profile.ID); lockReleased <- err }()
	select {
	case err := <-lockReleased:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("remote quota fetch held the account lock")
	}
	finish()
	flush := func() {
		t.Helper()
		if sent, err := r.client.FlushOne(context.Background()); err != nil || !sent {
			t.Fatal(sent, err)
		}
	}
	select {
	case <-reports:
		t.Fatal("quota was sent before the push ACK")
	case <-time.After(200 * time.Millisecond):
	}
	flush()
	if got := <-deliveries; !strings.HasSuffix(got, "/commands/"+op+"/result") {
		t.Fatal(got)
	}
	select {
	case report := <-reports:
		if report.AccountID != account || report.BindingGeneration != op || !syncValidHash(report.PayloadHash) ||
			len(report.Quotas) != 1 || report.Quotas[0].UsedPercent != 25 {
			t.Fatal("invalid async quota receipt", report)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("optional quota was not sent after push ACK")
	}
	// A pre-upgrade durable quota entry may still precede required work.
	if err := r.store.Queue("/machines/node-fixture/account-quota", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if err := r.emit("session-fixture", "assistant_message", "Fixture chat", nil); err != nil {
		t.Fatal(err)
	}
	next := Command{ID: "next-fixture", MachineID: "node-fixture"}
	if started, err := r.store.Begin(next, "fixture"); err != nil || !started {
		t.Fatal(started, err)
	}
	if err := r.store.Complete(next, map[string]any{"ok": true}); err != nil {
		t.Fatal(err)
	}
	flush()
	flush()
	flush()
	if chat, ack := <-deliveries, <-deliveries; !strings.HasSuffix(chat, "/events") || !strings.HasSuffix(ack, "/commands/next-fixture/result") {
		t.Fatal(chat, ack)
	}
	if _, queued := r.store.First(); queued || len(reports) != 0 || len(r.fatal) != 0 {
		t.Fatal("optional reporting interfered with required deliveries")
	}
}

func TestCatalogReviewObservationNeverBlocksDurableDelivery(t *testing.T) {
	r := catalogRuntime(t, nativeCatalogProfile(t, "acp", "acp"))
	started, release, received := make(chan struct{}), make(chan struct{}), make(chan string, 8)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var attempts int
	r.client.http.Transport = catalogHTTPTransport(func(req *http.Request) (*http.Response, error) {
		status, body := 200, `{"ok":true}`
		if strings.HasSuffix(req.URL.Path, "/catalog-observed") {
			attempts++
			var event Event
			if err := json.NewDecoder(req.Body).Decode(&event); err != nil {
				return nil, err
			}
			if attempts == 1 {
				close(started)
				select {
				case <-req.Context().Done():
					return nil, req.Context().Err()
				case <-release:
				}
			}
			received <- event.EventID
			status, body = 403, `{"error":{"code":"SESSION_FORBIDDEN","message":"Fixture rejection"}}`
		} else {
			received <- req.URL.Path
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	if !r.offerCatalogObservation("session-fixture", Event{EventID: "first", Type: "catalog_observed"}) {
		t.Fatal("first observation dropped")
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("optional sender did not start")
	}
	for _, id := range []string{"superseded", "latest"} {
		r.offerCatalogObservation("session-fixture", Event{EventID: id, Type: "catalog_observed"})
	}
	path := "/machines/node-fixture/sessions/session-fixture/events"
	if err := r.store.Queue(path, map[string]any{"events": []Event{{EventID: "before-upgrade", Type: "catalog_observed"}}}); err != nil {
		t.Fatal(err)
	}
	if err := r.emit("session-fixture", "assistant_message", "Fixture chat", nil); err != nil {
		t.Fatal(err)
	}
	if err := r.store.Queue("/machines/node-fixture/commands/open-fixture/result", map[string]bool{"ok": true}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if sent, err := r.client.FlushOne(context.Background()); err != nil || !sent {
			t.Fatal(sent, err)
		}
	}
	if got := <-received; !strings.HasSuffix(got, "/events") {
		t.Fatal(got)
	}
	if got := <-received; !strings.HasSuffix(got, "/result") {
		t.Fatal(got)
	}
	unblock()
	r.wg.Wait()
	if a, b := <-received, <-received; a != "first" || b != "latest" {
		t.Fatal(a, b)
	}
	if _, ok := r.store.First(); ok || len(r.fatal) != 0 {
		t.Fatal("optional observations leaked into durable delivery")
	}
}

func TestCatalogReviewLateModelRejectionRetriesOnlyBeforeProgress(t *testing.T) {
	for _, tc := range []struct {
		protocol, peer, model, expected string
		progress                        bool
	}{
		{"acp", "retry-acp", "reasoning", "small", false},
		{"pi-rpc", "retry-pi", "fixture/reasoning", "fixture/small", false},
		{"codex-app-server", "retry-codex", "m123", "m0", false},
		{"codex-app-server", "retry-codex-confirmed", "m123", "m0", false},
		{"codex-app-server", "retry-codex-with-progress", "m123", "", true},
	} {
		t.Run(tc.peer, func(t *testing.T) {
			profile := nativeCatalogProfile(t, tc.protocol, tc.peer)
			r := catalogRuntime(t, profile)
			if err := r.open(Command{ID: "open-fixture", Type: "open", MachineID: "node-fixture", SessionID: "session-fixture", Payload: map[string]any{"harnessId": profile.ID, "cwd": r.cfg.Roots[0]}}); err != nil {
				t.Fatal(err)
			}
			var confirmed NativeConfigResult
			future, err := r.beginPromptWithConfig(Command{ID: "prompt-fixture", SessionID: "session-fixture", Payload: map[string]any{"text": "Fixture prompt", "modelId": tc.model}}, &confirmed)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case err = <-future:
			case <-time.After(5 * time.Second):
				t.Fatal("fixture turn did not complete")
			}
			if tc.progress {
				if err == nil || confirmed.State == "confirmed" {
					t.Fatal("turn was retried after visible progress", confirmed, err)
				}
			} else if err != nil || confirmed.State != "confirmed" || confirmed.ModelID != tc.expected {
				t.Fatal("model rejection did not settle with the actually applied model", confirmed, err)
			}
			switch tc.peer {
			case "retry-acp":
				if confirmed.ConfigOptions["thought_level"] != "off" {
					t.Fatal("ACP did not confirm the replacement model's native setting", confirmed)
				}
			case "retry-pi":
				if confirmed.ConfigOptions["thinking_level"] != "off" {
					t.Fatal("Pi did not read the replacement model's native setting", confirmed)
				}
			case "retry-codex":
				if confirmed.ConfigOptions["reasoning_effort"] != "" {
					t.Fatal("Codex never returned a confirmed effort", confirmed)
				}
			case "retry-codex-confirmed":
				if confirmed.ConfigOptions["reasoning_effort"] != "actual-effort" {
					t.Fatal("Codex reported a different effort than the request", confirmed)
				}
			}
			prompts := 0
			for _, call := range catalogCalls(t, r.cfg.Roots[0]) {
				method := stringValue(call, "method")
				if method == "session/prompt" || method == "turn/start" || stringValue(call, "type") == "prompt" {
					prompts++
				}
			}
			if (tc.progress && prompts != 1) || (!tc.progress && prompts != 2) {
				t.Fatal("unexpected native prompt count", prompts)
			}
		})
	}
}

func TestCatalogReviewUnknownOptionAndDiagnosticDoNotFallback(t *testing.T) {
	options := []NativeConfigOption{{ID: "reasoning_effort", Options: []NativeConfigValue{{Value: "low"}}}}
	kept, dropped := compatibleModelOptions(options, map[string]string{"reasoning_effort": "unsupported", "reasoning_efort": "low"})
	if len(dropped) != 1 || dropped[0] != "reasoning_effort" || kept["reasoning_efort"] != "low" || validateConfigSelection(options, kept) == nil {
		t.Fatal(kept, dropped)
	}
	if modelUnavailable(errors.New("transport field: model_unavailable")) ||
		modelUnavailable(classifiedNativeError(map[string]any{"code": "invalid_parameter"}, "unexpected value", errors.New("diagnostics contain model_unavailable"))) ||
		modelUnavailable(classifiedNativeError(map[string]any{"code": "model_unavailable"}, "HTTP 401", errors.New("HTTP 401"))) {
		t.Fatal("an unrelated diagnostic or account failure was classified as model unavailability")
	}
}

func TestCatalogReviewResumeDoesNotPromoteHistoricalModel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	emit := func(string, string, map[string]any) error { return nil }
	t.Run("ACP", func(t *testing.T) {
		adapter, _ := NewACP(nativeCatalogProfile(t, "acp", "resume-acp"), t.TempDir(), emit)
		a := adapter.(*ACP)
		defer a.Close()
		if err := a.Configure(SessionOptions{ConfigOptions: map[string]string{"thought_level": "unavailable"}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := a.Open(ctx, "native-fixture"); err != nil {
			t.Fatal(err)
		}
		fallback := a.takeModelFallback()
		if fallback == nil || fallback.actual.State != "confirmed" || fallback.actual.ModelID != "reasoning" ||
			fallback.actual.ConfigOptions["thought_level"] != "deeper" {
			t.Fatal("ACP did not confirm the active effort", fallback)
		}
		result, err := a.Catalog(ctx)
		if err != nil || result.DefaultModelID != "" || result.Catalog.ModelID != "reasoning" {
			t.Fatal(result.DefaultModelID, result.Catalog, err)
		}
	})
	t.Run("Pi", func(t *testing.T) {
		cwd := t.TempDir()
		adapter, _ := NewPi(nativeCatalogProfile(t, "pi-rpc", "resume-pi"), cwd, emit)
		p := adapter.(*Pi)
		defer p.Close()
		if err := p.Configure(SessionOptions{SuppressReplay: true}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := p.Open(ctx, filepath.Join(cwd, "resume.jsonl")); err != nil {
			t.Fatal(err)
		}
		result, err := p.Catalog(ctx)
		if err != nil || result.DefaultModelID != "fixture/small" || result.Catalog.ModelID != "fixture/reasoning" {
			t.Fatal(result.DefaultModelID, result.Catalog, err)
		}
	})
}

func TestCatalogReviewInterruptDuringRetryPreparation(t *testing.T) {
	profile := nativeCatalogProfile(t, "codex-app-server", "retry-codex-interrupt")
	r := catalogRuntime(t, profile)
	cwd := r.cfg.Roots[0]
	const sessionID = "session-fixture"
	if err := r.open(Command{ID: "open-fixture", Type: "open", MachineID: "node-fixture", SessionID: sessionID,
		Payload: map[string]any{"harnessId": profile.ID, "cwd": cwd}}); err != nil {
		t.Fatal(err)
	}
	release := filepath.Join(cwd, "release-retry")
	defer func() { _ = os.WriteFile(release, nil, 0600) }()
	var confirmed NativeConfigResult
	future, err := r.beginPromptWithConfig(Command{ID: "prompt-fixture", SessionID: sessionID,
		Payload: map[string]any{"text": "Fixture prompt", "modelId": "m123"}}, &confirmed)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		if _, err := os.Stat(filepath.Join(cwd, "retry-preparing")); err == nil {
			break
		}
		if !wait(ctx, 10*time.Millisecond) {
			t.Fatal("retry did not reach model lookup")
		}
	}
	if err := r.execute(Command{ID: "interrupt-fixture", Type: "interrupt", SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-future:
		if !errors.Is(err, context.Canceled) || confirmed.State == "confirmed" {
			t.Fatal("interrupted retry reported a successful replacement", err, confirmed)
		}
	case <-ctx.Done():
		t.Fatal("interrupted retry kept waiting for the lookup")
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, call := range catalogCalls(t, cwd) {
		if stringValue(call, "method") == "turn/start" && stringValue(objectValue(call, "params"), "model") == "m0" {
			t.Fatal("the replacement turn was submitted after interrupt")
		}
	}
}

func TestCatalogReviewCodexOpenConfirmsOnlyReturnedSettings(t *testing.T) {
	profile := nativeCatalogProfile(t, "codex-app-server", "codex-open-no-effort-confirmation")
	r := catalogRuntime(t, profile)
	var confirmed NativeConfigResult
	err := r.openWithConfig(Command{ID: "open-fixture", Type: "open", MachineID: "node-fixture", SessionID: "session-fixture",
		Payload: map[string]any{"harnessId": profile.ID, "cwd": r.cfg.Roots[0], "modelId": "not-offered"}}, &confirmed)
	if err != nil || confirmed.State != "confirmed" || confirmed.ModelID != "m0" || len(confirmed.ConfigOptions) != 0 {
		t.Fatal("session open did not preserve partial native confirmation", confirmed, err)
	}
}

func TestCatalogFinalResumedAccountRotationReadsEffectiveEffort(t *testing.T) {
	for _, tc := range []struct {
		protocol, peer, option, model, nativeDefault string
		requested, effective                         string
		reselect                                     bool
	}{
		{"acp", "resume-acp-rotated", "thought_level", "reasoning", "", "deeper", "deep", true},
		{"pi-rpc", "rotated-resume-pi", "thinking_level", "fixture/reasoning", "fixture/small", "deeper", "deep", true},
		{"pi-rpc", "known-rotated-resume-pi", "thinking_level", "fixture/reasoning", "fixture/reasoning", "deeper", "deep", false},
		{"acp", "resume-acp-preserve", "thought_level", "reasoning", "", "ultra", "high", false},
		{"pi-rpc", "preserve-resume-pi", "thinking_level", "fixture/reasoning", "fixture/small", "ultra", "high", false},
	} {
		t.Run(tc.peer, func(t *testing.T) {
			profile := nativeCatalogProfile(t, tc.protocol, tc.peer)
			r := catalogRuntime(t, profile)
			cwd := r.cfg.Roots[0]
			ctx := nativeContext(t)
			emit := func(string, string, map[string]any) error { return nil }
			resume := "native-fixture"
			var adapter Adapter
			var err error
			if tc.protocol == "acp" {
				adapter, err = NewACP(profile, cwd, emit)
			} else {
				adapter, err = NewPi(profile, cwd, emit)
				resume = filepath.Join(cwd, "resume.jsonl")
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = adapter.Close() })
			config := adapter.(interface{ Configure(SessionOptions) error })
			if err := config.Configure(SessionOptions{SuppressReplay: true, ModelID: tc.model, ConfigOptions: map[string]string{tc.option: tc.requested}}); err != nil {
				t.Fatal(err)
			}
			if _, _, err := adapter.Open(ctx, resume); err != nil {
				t.Fatal(err)
			}
			var confirmed NativeConfigResult
			if !r.reportModelFallback("session-fixture", &ownedSession{adapter: adapter}, &confirmed) ||
				confirmed.State != "confirmed" || confirmed.ModelID != tc.model || confirmed.ConfigOptions[tc.option] != tc.effective {
				t.Fatal("fallback did not confirm the effective setting", confirmed)
			}
			item, ok := r.store.First()
			if !ok || !strings.Contains(string(item.Body), tc.option+" = "+tc.effective) || !strings.Contains(string(item.Body), tc.model) {
				t.Fatal("notice did not give the user the effective model and effort")
			}
			catalog, err := adapter.(interface {
				Catalog(context.Context) (InspectionResult, error)
			}).Catalog(ctx)
			if err != nil || catalog.DefaultModelID != tc.nativeDefault || catalog.Catalog.ModelID != tc.model {
				t.Fatal("resumed history was promoted into the native default", catalog.DefaultModelID, catalog.Catalog, err)
			}
			reselected := false
			var effortAttempts []string
			for _, call := range catalogCalls(t, cwd) {
				params := objectValue(call, "params")
				if stringValue(call, "type") == "set_thinking_level" {
					effortAttempts = append(effortAttempts, stringValue(call, "level"))
				} else if stringValue(call, "method") == "session/set_config_option" && stringValue(params, "configId") == tc.option {
					effortAttempts = append(effortAttempts, stringValue(params, "value"))
				}
				if stringValue(call, "type") == "set_model" || stringValue(call, "method") == "session/set_config_option" &&
					stringValue(objectValue(call, "params"), "configId") == "model" {
					reselected = true
				}
			}
			if reselected != tc.reselect {
				t.Fatal("model reselection must only recover a rejected active setting", reselected)
			}
			if tc.effective == "high" && (len(effortAttempts) != 1 || effortAttempts[0] != "ultra") {
				t.Fatal("fallback rewrote an already effective legal effort", effortAttempts)
			}
		})
	}
}
