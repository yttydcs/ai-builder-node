package platform

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

type ownedSession struct {
	caseID             string
	execution          caseExecution
	catalogOpenID      string
	observationMu      sync.Mutex
	observationHash    [32]byte
	persistArchive     bool
	archiveMode        string
	workspaceGrounding string
	archiveVendor      string
	turnHadProgress    bool
	turnCtx            context.Context
	turnCancel         context.CancelFunc
	turnFinished       chan struct{}
	lastErrorEvent     string
	processExited      bool
	autoApprove        bool
	adapter            Adapter
	busy               bool
	closed             bool
	cancel             context.CancelFunc
	caps               Capabilities
	ready              bool
	lastActive         time.Time
	nativeSessionID    string
	ctx                context.Context
	harnessID          string
	cwd                string
	projectID          string
	catalogSnapshot    catalogSnapshot
}
type Runtime struct {
	updateMode          string
	updating            bool
	stopForUpdate       context.CancelFunc
	quotaGeneration     map[string]string
	observations        map[string]Event
	observationRunning  bool
	quotaJobs           map[accountQuotaKey]context.CancelFunc
	gitMu               sync.Mutex
	scriptRuns          map[string]context.CancelFunc
	scriptDirectories   map[string]*scriptDirectoryGate
	aibPath             string
	resources           *resourceCollector
	cfg                 Config
	sandbox             *NodeSandbox
	store               *Store
	client              *Client
	instance            string
	mu                  sync.Mutex
	lifecycleMu         sync.Mutex // Serializes admission and hibernation through process cleanup.
	sessions            map[string]*ownedSession
	negotiated          map[string]Capabilities
	fatal               chan error
	ctx                 context.Context
	wg                  sync.WaitGroup
	queues              map[string]chan Command
	sessionPending      map[string]int
	discoveryMu         sync.RWMutex
	discovered          map[string]Harness
	probe               func([]HarnessConfig) []Harness
	catalogs            map[string]cachedCatalog
	catalogClock        uint64
	catalogVersions     map[string]uint64
	inspectionCancels   map[string]context.CancelFunc
	canceledInspections map[string]bool
	resourceSyncOnce    sync.Once
	resourceSync        *ResourceSync
	resourceSyncErr     error
	accountSyncOnce     sync.Once
	accounts            *AccountSync
	accountSyncErr      error
}

func NewRuntime(cfg Config, statePath string) (*Runtime, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(statePath) {
		return nil, errors.New("node state path must be absolute")
	}
	stateParent := filepath.Dir(statePath)
	suffix := []string{filepath.Base(statePath)}
	for {
		resolved, err := evalNodeSymlinks(stateParent)
		if err == nil {
			statePath = filepath.Join(append([]string{resolved}, suffix...)...)
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("resolve state parent: %w", err)
		}
		parent := filepath.Dir(stateParent)
		if parent == stateParent {
			return nil, errors.New("state parent cannot be resolved")
		}
		suffix = append([]string{filepath.Base(stateParent)}, suffix...)
		stateParent = parent
	}
	sandbox, err := initSandbox(&cfg, statePath)
	if err != nil {
		return nil, err
	}
	s, err := OpenStore(statePath, cfg.ControllerURL)
	if err != nil {
		return nil, err
	}
	aibPath, err := prepareAIB(statePath)
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("prepare aib CLI: %w", err)
	}
	known := map[string]Capabilities{}
	for _, p := range cfg.Harnesses {
		if caps, ok := s.KnownCapabilities(p.ID, profileFingerprint(p)); ok {
			known[p.ID] = caps
		}
	}
	return &Runtime{updateMode: localSelfUpdateMode(), aibPath: aibPath, cfg: cfg, sandbox: sandbox, store: s, client: NewClient(cfg.ControllerURL, s), instance: randomID(), sessions: map[string]*ownedSession{}, negotiated: known, fatal: make(chan error, 1), queues: map[string]chan Command{}, discovered: map[string]Harness{}, probe: func(profiles []HarnessConfig) []Harness { return discoverProfiles(profiles, !cfg.DisableAutoDiscovery) }}, nil
}
func profileFingerprint(p HarnessConfig) string {
	// Operational budgets do not change a native session's executable identity.
	p.StartupTimeoutSeconds = 0
	raw, _ := json.Marshal(p)
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:])
}

func (r *Runtime) machinePayload() map[string]any {
	r.mu.Lock()
	ids := []string{}
	for id, s := range r.sessions {
		if !s.closed {
			ids = append(ids, id)
		}
	}
	negotiated := make(map[string]Capabilities, len(r.negotiated))
	for id, caps := range r.negotiated {
		negotiated[id] = caps
	}
	settings := r.store.MachineSettings(r.cfg.Capacity)
	if r.resources == nil {
		r.resources = newResourceCollector()
	}
	collector := r.resources
	r.mu.Unlock()
	hs := make([]Harness, 0, len(r.cfg.Harnesses))
	r.discoveryMu.RLock()
	for _, profile := range r.cfg.Harnesses {
		h, ok := r.discovered[profile.ID]
		if !ok {
			h = Harness{ID: profile.ID, Name: profile.Name, Protocol: profile.Protocol, Reason: "Executable discovery pending; configure an absolute local executable if PATH lookup is slow."}
		}
		hs = append(hs, h)
	}
	r.discoveryMu.RUnlock()
	for i := range hs {
		if c, ok := negotiated[hs[i].ID]; ok && hs[i].Available {
			hs[i].Capabilities = c
			hs[i].Reason += " Last negotiated capabilities; native resume is rechecked during session initialization."
		}
		hs[i].Capabilities.Inspect = hs[i].Available
	}
	return map[string]any{"name": r.cfg.Name, "controllerUrl": r.cfg.ControllerURL, "os": runtime.GOOS, "arch": runtime.GOARCH, "version": BuildVersion, "nodeChannel": BuildChannel, "nodeCommit": BuildCommit, "buildTime": BuildTime, "selfUpdateMode": r.updateMode, "selfUpdate": true, "signedSelfUpdate": signedSelfUpdateEnabled(), "instanceId": r.instance, "caseExecutionVersion": 1, "capacity": settings.Capacity, "settingsVersion": settings.SettingsVersion, "machineSettings": true, "resources": collector.snapshot(), "roots": r.cfg.Roots, "harnesses": hs, "activeSessionIds": ids, "sessionConfig": true, "catalogProbe": true, "resourceSync": true, "accountSync": true, "workspaceProbe": true, "workspaceRuntime": true, "gitProxyRuntime": true, "worktreeIfGit": true, "aibRuntime": true, "cloudSkills": true, "scriptExecution": true, "nodeStorage": true, "storage": r.storageReport()}
}
func (r *Runtime) refreshProfile(profile HarnessConfig) {
	found := r.probe([]HarnessConfig{profile})
	if len(found) != 1 {
		return
	}
	r.discoveryMu.Lock()
	r.discovered[profile.ID] = found[0]
	r.discoveryMu.Unlock()
	if found[0].Available {
		if err := r.provisionBuiltinSkill(profile.ID); err != nil {
			slog.Warn("built-in ai-builder skill provisioning failed", "harnessId", profile.ID, "error", err)
		}
	}
}
func (r *Runtime) startDiscovery(ctx context.Context) {
	for _, profile := range r.cfg.Harnesses {
		r.wg.Add(1)
		go func(profile HarnessConfig) {
			defer r.wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				r.refreshProfile(profile)
				if !wait(ctx, time.Minute) {
					return
				}
			}
		}(profile)
	}
}
func (r *Runtime) heartbeatPayload() map[string]any {
	p := r.machinePayload()
	delete(p, "name")
	return p
}
func (r *Runtime) Run(ctx context.Context) error {
	defer r.store.Close()
	runCtx, cancel := context.WithCancel(ctx)
	ctx = runCtx
	r.ctx, r.stopForUpdate = runCtx, cancel
	r.startDiscovery(runCtx)
	defer func() { cancel(); r.shutdown(); r.wg.Wait() }()
	id, _ := r.store.Credentials()
	if id == "" {
		for _, profile := range r.cfg.Harnesses {
			r.refreshProfile(profile)
		}
		payload := r.machinePayload()
		delete(payload, "activeSessionIds")
		if err := r.client.Enroll(ctx, payload, os.Getenv("AI_BUILDER_ENROLLMENT_TOKEN")); err != nil {
			return err
		}
	}
	// Transient transport failures never cancel owned subprocess contexts.
	r.wg.Add(4)
	go func() { defer r.wg.Done(); r.heartbeatLoop(ctx) }()
	go func() { defer r.wg.Done(); r.outboxLoop(ctx) }()
	go func() { defer r.wg.Done(); r.remoteRelayLoop(ctx) }()
	go func() { defer r.wg.Done(); r.storageRelayLoop(ctx) }()
	if r.cfg.IdleSessionTimeoutSeconds > 0 {
		r.wg.Add(1)
		go func() { defer r.wg.Done(); r.idleSessionLoop(ctx) }()
	}
	delay := time.Duration(r.cfg.PollIntervalMS) * time.Millisecond
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-r.fatal:
			return err
		default:
		}
		if r.store.outboxFull() {
			if !wait(ctx, delay) {
				return nil
			}
			continue
		}
		commands, err := r.client.Commands(ctx)
		if err != nil {
			if permanentControllerError(err) {
				return fmt.Errorf("controller contract or authorization rejected this Node; fix configuration before restarting: %w", err)
			}
			slog.Warn("command poll failed", "error", err)
			if !wait(ctx, delay) {
				return nil
			}
			delay = min(delay*2, 10*time.Second)
			continue
		}
		delay = time.Duration(r.cfg.PollIntervalMS) * time.Millisecond
		for _, c := range commands {
			if err := r.dispatch(c); err != nil {
				return err
			}
		}
		if !wait(ctx, delay) {
			return nil
		}
	}
}
func (r *Runtime) heartbeatLoop(ctx context.Context) {
	for {
		if err := r.client.Heartbeat(ctx, r.heartbeatPayload()); err != nil && ctx.Err() == nil {
			if permanentControllerError(err) {
				r.fail(fmt.Errorf("controller rejected Node heartbeat; pending data is retained: %w", err))
				return
			}
			slog.Warn("heartbeat failed; owned Harnesses retained", "error", err)
		}
		if !wait(ctx, time.Duration(r.cfg.HeartbeatIntervalMS)*time.Millisecond) {
			return
		}
	}
}
func (r *Runtime) idleSessionLoop(ctx context.Context) {
	for wait(ctx, 30*time.Second) {
		if err := r.reclaimIdleSessions(time.Now()); err != nil {
			slog.Warn("idle session reclaim failed", "error", err)
		}
	}
}

func (r *Runtime) reclaimIdleSessions(now time.Time) error {
	if r.cfg.IdleSessionTimeoutSeconds < 0 {
		return nil
	}
	timeout := time.Duration(r.cfg.IdleSessionTimeoutSeconds) * time.Second
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	r.mu.Lock()
	expired := make(map[string]*ownedSession)
	for id, s := range r.sessions {
		if s.ready && !s.busy && !s.closed && s.caps.Resume && s.nativeSessionID != "" && now.Sub(s.lastActive) >= timeout {
			s.closed = true
			delete(r.sessions, id)
			expired[id] = s
		}
	}
	r.mu.Unlock()
	var err error
	for id, s := range expired {
		closeErr, cleanupErr := r.hibernate(id, s, false)
		err = errors.Join(err, closeErr, cleanupErr)
	}
	return err
}

// hibernate finishes cleanup after a session is removed under mu, with lifecycleMu held.
func (r *Runtime) hibernate(id string, s *ownedSession, allowArchiveFailure bool) (closeErr, err error) {
	if archiveErr := r.persistSessionArchive(id, s); archiveErr != nil {
		message := "平台会话归档失败，保留当前 Worker 会话以便重试。"
		if allowArchiveFailure {
			message = "平台会话归档失败。Worker 将继续回收，恢复时可能只能使用之前的归档。"
			slog.Warn("worker reclaim proceeding after session archive failed", "sessionId", id)
		} else {
			r.mu.Lock()
			s.closed = false
			r.sessions[id] = s
			r.mu.Unlock()
		}
		noticeErr := r.emit(id, "notice", message, map[string]any{"kind": "platform_archive_failed", "reclaimContinuing": allowArchiveFailure})
		if !allowArchiveFailure {
			return nil, errors.Join(archiveErr, noticeErr)
		}
		if noticeErr != nil {
			r.fail(noticeErr)
		}
	}
	s.cancel()
	closeErr = s.adapter.Close()
	stateErr := r.store.SetActive(id, false)
	if stateErr != nil {
		r.fail(stateErr)
	}
	emitErr := r.emit(id, "status", "", map[string]any{"status": "idle", "hibernated": true})
	return closeErr, errors.Join(stateErr, emitErr)
}
func (r *Runtime) outboxLoop(ctx context.Context) {
	delay := 100 * time.Millisecond
	for {
		sent, err := r.client.FlushOne(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if permanentControllerError(err) {
				r.fail(fmt.Errorf("controller permanently rejected durable outbox data; entries are retained. Check matching contract versions/credentials and restart after fixing: %w", err))
				return
			}
			slog.Warn("durable outbox delivery deferred", "error", err)
			delay = min(delay*2, 10*time.Second)
		} else {
			delay = 100 * time.Millisecond
		}
		if sent {
			continue
		}
		if !wait(ctx, delay) {
			return
		}
	}
}
func wait(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
func (r *Runtime) dispatch(c Command) error {
	id, _ := r.store.Credentials()
	validSession := safeID.MatchString(c.SessionID)
	if c.Type == "worktree_cleanup" || c.Type == "self_update" || c.Type == "script_start" || c.Type == "script_cancel" || c.Type == "repo_sync" || c.Type == "git_diff" || caseGitCommand(c) || c.Type == "case_merge_back" || c.Type == "workspace_probe" || c.Type == "workspace_files" || c.Type == "inspect" || c.Type == "inspect_cancel" || c.Type == "harness_sync" || c.Type == "machine_settings" || c.Type == "account_sync" || workspaceCommand(c.Type) {
		validSession = c.SessionID == ""
	}
	if c.MachineID != id || !safeID.MatchString(c.ID) || !validSession {
		return errors.New("controller supplied an invalid or foreign command identity")
	}
	raw, _ := json.Marshal(c)
	hash := sha256.Sum256(raw)
	fresh, err := r.store.Begin(c, hex.EncodeToString(hash[:]))
	if err != nil {
		return err
	}
	if !fresh {
		return nil
	}
	if c.Type == "script_start" || c.Type == "script_cancel" {
		return r.dispatchScript(c)
	}
	r.mu.Lock()
	queueKey := c.SessionID
	if workspaceCommand(c.Type) || c.Type == "case_merge_back" {
		queueKey = "#workspaces"
	} else if c.Type == "repo_sync" {
		queueKey = "#repo-sync"
	} else if c.Type == "worktree_cleanup" || c.Type == "git_diff" || caseGitCommand(c) {
		queueKey = "#git-diff"
	} else if c.Type == "workspace_probe" || c.Type == "workspace_files" {
		queueKey = "#workspace-probe"
	} else if c.Type == "inspect" {
		queueKey = "#inspections"
	} else if c.Type == "harness_sync" {
		queueKey = "#resource-sync"
	} else if c.Type == "machine_settings" {
		queueKey = "#machine-settings"
	} else if c.Type == "account_sync" {
		queueKey = "#account-sync"
	} else if c.Type == "self_update" {
		queueKey = "#self-update"
	}
	queue := r.queues[queueKey]
	if queue == nil {
		queue = make(chan Command, 256)
		r.queues[queueKey] = queue
		r.wg.Add(1)
		go r.sessionWorker(queueKey, queue)
	}
	// Count senders before unlocking so a full queue can drain without holding mu.
	if !strings.HasPrefix(queueKey, "#") {
		if r.sessionPending == nil {
			r.sessionPending = make(map[string]int)
		}
		r.sessionPending[queueKey]++
	}
	r.mu.Unlock()
	select {
	case queue <- c:
		return nil
	case <-r.ctx.Done():
		return r.ctx.Err()
	}
}
func (r *Runtime) sessionWorker(key string, queue chan Command) {
	defer r.wg.Done()
	for {
		select {
		case <-r.ctx.Done():
			return
		case c := <-queue:
			if c.Type == "self_update" {
				r.runSelfUpdate(c)
				continue
			}
			if workspaceCommand(c.Type) {
				if err := r.store.Complete(c, r.runWorkspace(c)); err != nil {
					r.fail(err)
				}
				continue
			}
			if c.Type == "case_merge_back" {
				if err := r.store.Complete(c, r.runCaseMergeBack(c)); err != nil {
					r.fail(err)
				}
				continue
			}
			if c.Type == "repo_sync" || c.Type == "git_diff" || caseGitCommand(c) {
				result := map[string]any{}
				var err error
				if caseGitCommand(c) {
					var data caseGitResult
					data, err = r.caseGit(c)
					if err == nil {
						result["caseGit"] = data
					}
				} else if c.Type == "repo_sync" {
					r.gitMu.Lock()
					_, err = r.syncManaged(c)
					r.gitMu.Unlock()
				} else {
					var data GitDiff
					data, err = r.gitDiff(c)
					if err == nil {
						result["gitDiff"] = data
					}
				}
				result["ok"] = err == nil
				if err != nil {
					result["error"] = shortText(err.Error(), 2048)
				}
				if err := r.store.Complete(c, result); err != nil {
					r.fail(err)
				}
				continue
			}
			if c.Type == "workspace_probe" || c.Type == "workspace_files" {
				var data any
				var err error
				key := "workspaceProbe"
				if c.Type == "workspace_files" {
					data, err = r.workspaceFiles(c)
					key = "workspaceFiles"
				} else {
					data, err = r.workspaceProbe(c)
				}
				result := map[string]any{"ok": err == nil}
				if err != nil {
					result["error"] = shortText(err.Error(), 2048)
				} else {
					result[key] = data
				}
				if err := r.store.Complete(c, result); err != nil {
					r.fail(err)
				}
				continue
			}
			if c.Type == "account_sync" {
				data, err := r.accountSync(c)
				result := map[string]any{"ok": err == nil}
				if err != nil {
					result["error"] = shortText(err.Error(), 2048)
				} else {
					result["accountSyncResult"] = data
				}
				if completeErr := r.store.Complete(c, result); completeErr != nil {
					r.fail(completeErr)
				} else if err == nil && data.Action == "push" && data.Applied {
					r.scheduleAccountQuota(c, data)
				}
				continue
			}
			if c.Type == "machine_settings" {
				if err := r.machineSettings(c); err != nil {
					r.fail(err)
				}
				continue
			}
			if c.Type == "harness_sync" {
				data, err := r.harnessSync(c)
				result := map[string]any{"ok": err == nil}
				if err != nil {
					result["error"] = shortText(err.Error(), 2048)
				} else {
					result["syncResult"] = data
				}
				if err = r.store.Complete(c, result); err != nil {
					r.fail(err)
				}
				continue
			}
			if c.Type == "inspect" {
				data, err := r.inspection(c)
				result := map[string]any{"ok": err == nil}
				if err != nil {
					result["error"] = shortText(err.Error(), 2048)
				} else {
					result["data"] = data
				}
				if err = r.store.Complete(c, result); err != nil {
					r.fail(err)
				}
				continue
			}
			if c.Type == "message" || c.Type == "steer" {
				var confirmed NativeConfigResult
				future, err := r.beginPromptWithConfig(c, &confirmed)
				if err != nil {
					r.completeCommandWithConfig(c, err, false, confirmed)
					break
				}
				r.wg.Add(1)
				go func(c Command) {
					defer r.wg.Done()
					err := <-future
					r.mu.Lock()
					s := r.sessions[c.SessionID]
					owned := s != nil && !s.closed
					r.mu.Unlock()
					r.completeCommandWithConfig(c, err, owned, confirmed)
				}(c)
			} else if c.Type == "open" {
				var confirmed NativeConfigResult
				err := r.openWithConfig(c, &confirmed)
				r.completeCommandWithConfig(c, err, true, confirmed)
			} else {
				err := r.execute(c)
				r.completeCommand(c, err, false)
			}
		}
		if !strings.HasPrefix(key, "#") && r.releaseSessionCommand(key, queue) {
			return
		}
	}
}
func (r *Runtime) releaseSessionCommand(key string, queue chan Command) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessionPending[key]--
	if r.sessionPending[key] > 0 {
		return false
	}
	delete(r.sessionPending, key)
	delete(r.queues, key)
	close(queue)
	return true
}
func (r *Runtime) completeCommand(c Command, err error, report bool) {
	r.completeCommandWithConfig(c, err, report, NativeConfigResult{})
}

func (r *Runtime) completeCommandWithConfig(c Command, err error, report bool, confirmed NativeConfigResult) {
	result := map[string]any{"ok": err == nil}
	if confirmed.State == "confirmed" {
		result["configResult"] = confirmed
	}
	var configurationError *nativeConfigurationError
	if (c.Type == "open" || c.Type == "message" || c.Type == "steer") && errors.As(err, &configurationError) {
		result["configResult"] = configurationError.Result
	}
	if err != nil {
		result["error"] = shortText(err.Error(), 2048)
		var failure *AccountFailureInfo
		if c.Type == "open" || c.Type == "message" || c.Type == "steer" {
			var turnError *accountTurnError
			if errors.As(err, &turnError) {
				failure = turnError.info
			} else {
				failure = classifyAccountFailure(err, "", false)
			}
		}
		if failure != nil {
			result["accountFailure"] = failure
		} else if report {
			_ = r.emit(c.SessionID, "error", err.Error(), nil)
		}
		r.mu.Lock()
		s := r.sessions[c.SessionID]
		exited := s != nil && s.processExited
		r.mu.Unlock()
		if exited && failure == nil {
			_ = r.emit(c.SessionID, "status", "", map[string]any{"status": "interrupted"})
		}
	}
	if err := r.store.Complete(c, result); err != nil {
		r.fail(err)
	}
}

var errNoActiveNativeTurn = errors.New("Harness has no active turn to interrupt")

func (r *Runtime) execute(c Command) error {
	switch c.Type {
	case "worktree_cleanup":
		return r.cleanupGitWorktree(c)
	case "open":
		return r.open(c)
	case "inspect_cancel":
		return r.cancelInspection(c)
	case "message", "steer":
		return r.prompt(c)
	case "set_auto_approve":
		if err := payloadKeys(c.Payload, "autoApprove"); err != nil {
			return err
		}
		enabled, ok := c.Payload["autoApprove"].(bool)
		if !ok {
			return errors.New("autoApprove must be a boolean")
		}
		r.mu.Lock()
		s := r.sessions[c.SessionID]
		if s == nil || s.closed {
			r.mu.Unlock()
			return nil
		}
		r.mu.Unlock()
		resolved, remaining, err := s.setAutoApprove(r.ctx, enabled)
		if err != nil {
			return err
		}
		if resolved > 0 && remaining == 0 {
			r.mu.Lock()
			busy := s.busy
			r.mu.Unlock()
			status := "idle"
			if busy {
				status = "running"
			}
			return r.emit(c.SessionID, "status", "", map[string]any{"status": status})
		}
		return nil
	case "reclaim":
		if raw, ok := c.Payload["allowArchiveFailure"]; ok {
			if _, ok := raw.(bool); !ok {
				return errors.New("allowArchiveFailure must be boolean")
			}
		}
		if err := payloadKeys(c.Payload, "allowArchiveFailure"); err != nil {
			return err
		}
		r.lifecycleMu.Lock()
		defer r.lifecycleMu.Unlock()
		r.mu.Lock()
		s := r.sessions[c.SessionID]
		if s == nil || s.closed {
			r.mu.Unlock()
			return nil
		}
		if !s.ready || s.busy {
			r.mu.Unlock()
			return errors.New("session is opening or running; reclaim requires an idle session")
		}
		s.closed = true
		delete(r.sessions, c.SessionID)
		r.mu.Unlock()
		closeErr, err := r.hibernate(c.SessionID, s, boolValue(c.Payload, "allowArchiveFailure"))
		return errors.Join(closeErr, err)
	case "interrupt":
		if err := payloadKeys(c.Payload); err != nil {
			return err
		}
		s, err := r.session(c.SessionID)
		if err != nil {
			return err
		}
		if !s.caps.Interrupt {
			return errors.New("Harness does not support interrupt")
		}
		r.mu.Lock()
		cancelTurn := s.turnCancel
		if cancelTurn != nil {
			cancelTurn()
		}
		r.mu.Unlock()
		ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
		defer cancel()
		err = s.adapter.Interrupt(ctx)
		if cancelTurn != nil && errors.Is(err, errNoActiveNativeTurn) {
			return nil
		}
		return err
	case "permission":
		if err := payloadKeys(c.Payload, "requestId", "optionId"); err != nil {
			return err
		}
		s, err := r.session(c.SessionID)
		if err != nil {
			return err
		}
		if !s.caps.Permissions {
			return errors.New("Harness has no supported permission interface")
		}
		if err := s.adapter.Permission(r.ctx, stringValue(c.Payload, "requestId"), stringValue(c.Payload, "optionId")); err != nil {
			return err
		}
		if checker, ok := s.adapter.(interface{ HasPendingPermissions() bool }); ok && checker.HasPendingPermissions() {
			return r.emit(c.SessionID, "status", "", map[string]any{"status": "waiting_permission"})
		}
		r.mu.Lock()
		busy := s.busy
		r.mu.Unlock()
		status := "idle"
		if busy {
			status = "running"
		}
		return r.emit(c.SessionID, "status", "", map[string]any{"status": status})
	case "close":
		if err := payloadKeys(c.Payload); err != nil {
			return err
		}
		r.lifecycleMu.Lock()
		defer r.lifecycleMu.Unlock()
		r.mu.Lock()
		s := r.sessions[c.SessionID]
		if s != nil {
			if !s.ready {
				r.mu.Unlock()
				return errors.New("session is still opening; retry close after initialization finishes")
			}
			s.closed = true
			delete(r.sessions, c.SessionID)
		}
		r.mu.Unlock()
		if s != nil {
			s.cancel()
			closeErr := s.adapter.Close()
			stateErr := r.store.SetActive(c.SessionID, false)
			if err := errors.Join(closeErr, stateErr); err != nil {
				return err
			}
		}
		dir, err := r.attachmentDirectory(c.SessionID)
		if err != nil {
			return err
		}
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("clean session attachments: %w", err)
		}
		return r.emit(c.SessionID, "status", "", map[string]any{"status": "closed"})
	default:
		return errors.New("unsupported command type")
	}
}
func payloadKeys(p map[string]any, allowed ...string) error {
	for k := range p {
		found := false
		for _, a := range allowed {
			if k == a {
				found = true
			}
		}
		if !found {
			return fmt.Errorf("unsupported command payload field %q", k)
		}
	}
	return nil
}
func (r *Runtime) open(c Command) error { return r.openWithConfig(c, nil) }

func (r *Runtime) openWithConfig(c Command, confirmed *NativeConfigResult) error {
	if err := payloadKeys(c.Payload, "harnessId", "cwd", "title", "resumeSessionId", "suppressReplay", "projectId", "scopeCwd", "modelId", "configOptions", "runtimeEndpoint", "sessionToken", "worktree", "worktreeIfGit", "locationMode", "repoManifest", "gitCredential", "gitCredentials", "gitBootstrapProxy", "gitProxyHosts", "uncommittedPatch", "autoApprove", "resetAutoApprove", "persistArchive", "restoreArchive", "restoreNativeOnly", "archiveWorktreeSource", "archiveMode", "workspace", "caseId", "caseExecution", "caseGitRef", "caseConflictHead", "caseCandidate"); err != nil {
		return err
	}
	if value, ok := c.Payload["autoApprove"]; ok {
		if _, ok := value.(bool); !ok {
			return errors.New("autoApprove must be a boolean")
		}
	}
	if value, ok := c.Payload["resetAutoApprove"]; ok {
		if _, ok := value.(bool); !ok {
			return errors.New("resetAutoApprove must be a boolean")
		}
	}
	execution, err := executionOf(c)
	if err != nil {
		return err
	}
	if execution.CaseID != "" {
		c.Payload["caseId"] = execution.CaseID
		if stringValue(c.Payload, "uncommittedPatch") != "" || boolValue(c.Payload, "worktreeIfGit") {
			return errors.New("Case requires an isolated pinned worktree")
		}
	}
	if raw, ok := c.Payload["caseGitRef"]; ok {
		ref, ok := raw.(string)
		if !ok || execution.CaseID != "" && !caseCommit(ref) || !caseWorktreeRef(ref) || stringValue(c.Payload, "caseId") == "" || !boolValue(c.Payload, "worktree") {
			return errors.New("caseGitRef requires a case worktree and a Git branch or full commit ID")
		}
	}
	if value, ok := c.Payload["suppressReplay"]; ok {
		if _, ok := value.(bool); !ok {
			return errors.New("suppressReplay must be a boolean")
		}
	}
	for _, key := range []string{"persistArchive", "restoreArchive", "restoreNativeOnly", "worktreeIfGit"} {
		if value, exists := c.Payload[key]; exists {
			if _, ok := value.(bool); !ok {
				return errors.New(key + " must be a boolean")
			}
		}
	}
	archiveMode := stringValue(c.Payload, "archiveMode")
	restoreMode := archiveMode
	if boolValue(c.Payload, "restoreNativeOnly") {
		if !boolValue(c.Payload, "restoreArchive") || c.Payload["workspace"] == nil || boolValue(c.Payload, "worktree") {
			return errors.New("restoreNativeOnly requires a shared workspace archive restore")
		}
		restoreMode = "native_only"
	}
	if raw, ok := c.Payload["archiveMode"]; ok && (raw != "native_only" || !boolValue(c.Payload, "persistArchive")) {
		return errors.New("invalid archiveMode")
	}
	suppressReplay := boolValue(c.Payload, "suppressReplay")
	if value, ok := c.Payload["worktree"]; ok {
		if _, ok := value.(bool); !ok {
			return errors.New("worktree must be a boolean")
		}
	}
	if boolValue(c.Payload, "restoreArchive") && restoreMode != "native_only" && boolValue(c.Payload, "worktree") {
		if err := r.prepareArchiveWorktree(c); err != nil {
			return err
		}
	}
	if (stringValue(c.Payload, "resumeSessionId") == "" || boolValue(c.Payload, "restoreArchive")) && stringValue(c.Payload, "locationMode") == "managed" {
		if boolValue(c.Payload, "worktree") {
			if _, err := r.gitDirectory(stringValue(c.Payload, "cwd")); err != nil {
				return err
			}
		} else {
			if _, err := r.ensureManagedPrimary(c); err != nil {
				return err
			}
		}
	}
	if value, ok := c.Payload["uncommittedPatch"]; ok {
		patch, valid := value.(string)
		if !valid || len(patch) > 512<<10 {
			return errors.New("uncommittedPatch must be a string up to 512 KiB")
		}
		if patch != "" && (!boolValue(c.Payload, "worktree") || stringValue(c.Payload, "resumeSessionId") != "") {
			return errors.New("uncommittedPatch requires a new worktree session")
		}
	}
	if boolValue(c.Payload, "restoreArchive") && restoreMode != "native_only" {
		if err := r.prepareArchiveDirectory(stringValue(c.Payload, "cwd")); err != nil {
			return err
		}
	}
	cwd, err := AllowedDirectory(r.cfg.Roots, stringValue(c.Payload, "cwd"))
	if err != nil {
		return err
	}
	var profile HarnessConfig
	for _, p := range r.cfg.Harnesses {
		if p.ID == stringValue(c.Payload, "harnessId") {
			profile = p
			break
		}
	}
	if profile.ID == "" {
		return errors.New("Harness is not configured on this Node")
	}
	startupTimeout, err := profile.startupTimeout()
	if err != nil {
		return err
	}
	profileHash := profileFingerprint(profile)
	modelID := stringValue(c.Payload, "modelId")
	if raw, exists := c.Payload["modelId"]; exists {
		if _, ok := raw.(string); !ok {
			return errors.New("modelId must be a string")
		}
	}
	if err := validateModelID(modelID); err != nil {
		return err
	}
	configOptions, err := decodeConfigOptions(c.Payload["configOptions"])
	if err != nil {
		return err
	}
	projectID := stringValue(c.Payload, "projectId")
	if raw, exists := c.Payload["projectId"]; exists {
		if _, ok := raw.(string); !ok || !safeID.MatchString(projectID) {
			return errors.New("invalid project identity")
		}
	}
	if raw, exists := c.Payload["scopeCwd"]; exists {
		if _, ok := raw.(string); !ok {
			return errors.New("scopeCwd must be a directory string")
		}
	}
	cwd, err = scopedDirectory(r.cfg.Roots, cwd, stringValue(c.Payload, "scopeCwd"), projectID)
	if err != nil {
		return err
	}
	resolved, err := resolveExecutable(profile.Command, !r.cfg.DisableAutoDiscovery)
	if err != nil {
		return errors.New("configured Harness executable could not be found")
	}
	profile.Command = resolved
	profile = r.withAccountEnv(profile)
	profile, err = r.runtimeProfile(profile, c)
	if err != nil {
		return err
	}
	resume := stringValue(c.Payload, "resumeSessionId")
	if len(resume) > 4096 || strings.ContainsRune(resume, 0) {
		return errors.New("native resume identity is invalid")
	}
	if boolValue(c.Payload, "restoreArchive") {
		restoreCtx, restoreCancel := context.WithTimeout(r.ctx, 15*time.Second)
		raw, restoreErr := r.client.sessionArchive(restoreCtx, c.SessionID, nil)
		if restoreErr == nil {
			resume, restoreErr = restoreSessionArchiveMode(restoreCtx, raw, cwd, accountVendor(profile), resume, restoreMode)
		}
		restoreCancel()
		if restoreErr != nil {
			return restoreErr
		}
		if resume != "" {
			if err := r.store.SaveNativeBinding(profileHash, resume, cwd, projectID); err != nil {
				return err
			}
		}
	}
	if resume != "" {
		if err := r.verifyResume(profile, profileHash, cwd, projectID, resume); err != nil {
			return err
		}
	}
	if boolValue(c.Payload, "worktree") && resume == "" {
		worktreeDir, branch, err := r.createWorktree(c)
		switch {
		case errors.Is(err, errWorktreeRequiresGit) && boolValue(c.Payload, "worktreeIfGit") && stringValue(c.Payload, "locationMode") != "managed":
			if err := checkOutsideGitWorktree(cwd); err != nil {
				return err
			}
			if err := r.emit(c.SessionID, "worktree_not_needed", "", nil); err != nil {
				return err
			}
		case err != nil:
			return err
		default:
			cwd = worktreeDir
			data := map[string]any{"cwd": cwd, "branch": branch}
			if stringValue(c.Payload, "caseId") != "" {
				repos, err := r.gitRepos(r.ctx, cwd)
				if err != nil {
					return err
				}
				if len(repos) == 1 && repos[0] == cwd {
					base, err := runGit(r.ctx, cwd, nil, nil, "rev-parse", "HEAD")
					if err != nil {
						return err
					}
					data["baseCommit"] = strings.TrimSpace(base)
					if candidate := stringValue(c.Payload, "caseCandidate"); candidate != "" {
						if strings.TrimSpace(base) != candidate {
							return errors.New("Case candidate changed before worktree ready")
						}
						data["baseCommit"] = stringValue(c.Payload, "caseGitRef")
					}
					if execution.CaseID != "" {
						data["caseExecution"] = execution
					}
				} else if execution.CaseID != "" {
					return errors.New("Case worktree requires one repository")
				}
			}
			if err := r.emit(c.SessionID, "worktree_ready", "", data); err != nil {
				return err
			}
		}
	}
	grounding, err := r.configureWorkspaceProfile(&profile, c, cwd)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(r.ctx)
	s := &ownedSession{execution: execution, caseID: stringValue(c.Payload, "caseId"), workspaceGrounding: grounding, archiveMode: archiveMode, catalogOpenID: c.ID, persistArchive: boolValue(c.Payload, "persistArchive"), archiveVendor: accountVendor(profile), autoApprove: boolValue(c.Payload, "autoApprove"), cancel: cancel, ctx: ctx, harnessID: profile.ID, cwd: cwd, projectID: projectID, catalogSnapshot: r.catalogSnapshot(profile)}
	r.lifecycleMu.Lock()
	r.mu.Lock()
	if r.updating {
		r.mu.Unlock()
		r.lifecycleMu.Unlock()
		cancel()
		return errors.New("Node is restarting for an update")
	}
	if _, ok := r.sessions[c.SessionID]; ok {
		r.mu.Unlock()
		r.lifecycleMu.Unlock()
		cancel()
		return errors.New("platform session is already open")
	}
	var evictedID string
	var evicted *ownedSession
	if len(r.sessions)+len(r.scriptRuns) >= r.store.MachineSettings(r.cfg.Capacity).Capacity {
		for id, candidate := range r.sessions {
			if candidate.ready && !candidate.busy && !candidate.closed && (evicted == nil || candidate.lastActive.Before(evicted.lastActive)) {
				evictedID, evicted = id, candidate
			}
		}
		if evicted == nil {
			r.mu.Unlock()
			r.lifecycleMu.Unlock()
			cancel()
			return errors.New("Node session capacity is full")
		}
		evicted.closed = true
		delete(r.sessions, evictedID)
	}
	r.sessions[c.SessionID] = s
	r.mu.Unlock()
	if evicted != nil {
		var closeErr error
		closeErr, err = r.hibernate(evictedID, evicted, false)
		if closeErr != nil {
			slog.Warn("evicted session close failed", "sessionId", evictedID, "error", closeErr)
		}
	}
	if err != nil {
		r.mu.Lock()
		delete(r.sessions, c.SessionID)
		r.mu.Unlock()
		r.lifecycleMu.Unlock()
		cancel()
		return err
	}
	r.lifecycleMu.Unlock()
	var opening atomic.Bool
	opening.Store(true)
	emit := func(kind, text string, data map[string]any) error {
		if suppressReplay && opening.Load() && (kind == "user_message" || kind == "assistant_delta" || kind == "assistant_message" || kind == "tool_call" || kind == "tool_result" || kind == "notice") {
			return nil
		}
		return r.emit(c.SessionID, kind, text, data)
	}
	newAdapter := func() (Adapter, error) {
		switch profile.Protocol {
		case "acp":
			adapter, err := NewACP(profile, cwd, emit)
			if err == nil {
				acp := adapter.(*ACP)
				acp.onCatalogUpdate = func() {
					r.mu.Lock()
					ready := s.ready && !s.closed && s.adapter == acp
					r.mu.Unlock()
					if ready {
						r.observeCatalog(c.SessionID, s, acp)
					}
				}
			}
			return adapter, err
		case "codex-app-server":
			return NewCodex(profile, cwd, emit)
		case "pi-rpc":
			return NewPi(profile, cwd, emit)
		}
		return nil, errors.New("unsupported Harness protocol")
	}
	adapter, err := newAdapter()
	r.mu.Lock()
	s.adapter = adapter
	alreadyClosed := s.closed || ctx.Err() != nil
	r.mu.Unlock()
	if alreadyClosed {
		cancel()
		if adapter != nil {
			_ = adapter.Close()
		}
		return context.Canceled
	}
	if err == nil {
		if advanced, ok := adapter.(advancedAdapter); ok {
			err = advanced.Configure(SessionOptions{AutoApprove: s.autoApprove, ResetAutoApprove: boolValue(c.Payload, "resetAutoApprove"), ModelID: modelID, ProjectID: projectID, ConfigOptions: configOptions, SuppressReplay: suppressReplay})
		} else if modelID != "" || len(configOptions) > 0 {
			err = errors.New("Harness does not support model selection")
		}
	}
	if err == nil {
		var native string
		var caps Capabilities
		openCtx, openCancel := context.WithTimeout(ctx, startupTimeout)
		native, caps, err = s.adapter.Open(openCtx, resume)
		if err != nil && resume != "" && boolValue(c.Payload, "restoreArchive") && classifyAccountFailure(err, "", false) == nil && openCtx.Err() == nil {
			_ = s.adapter.Close()
			adapter, err = newAdapter()
			if err == nil {
				if advanced, ok := adapter.(advancedAdapter); ok {
					err = advanced.Configure(SessionOptions{AutoApprove: s.autoApprove, ResetAutoApprove: boolValue(c.Payload, "resetAutoApprove"), ModelID: modelID, ProjectID: projectID, ConfigOptions: configOptions, SuppressReplay: true})
				}
			}
			if err == nil {
				r.mu.Lock()
				s.adapter = adapter
				r.mu.Unlock()
				native, caps, err = adapter.Open(openCtx, "")
			}
			if err == nil {
				_ = r.emit(c.SessionID, "notice", "已恢复工作区与平台会话上下文，将在新的原生线程中继续。", map[string]any{"kind": "platform_context_restored"})
			}
		}
		openCancel()
		opening.Store(false)
		if err == nil {
			if persistErr := r.store.SaveNativeBinding(profileHash, native, cwd, projectID); persistErr != nil {
				err = persistErr
			}
		}
		if err == nil {
			if persistErr := r.store.SaveCapabilities(profile.ID, profileHash, caps); persistErr != nil {
				cancel()
				_ = s.adapter.Close()
				r.fail(persistErr)
				return persistErr
			}
			if persistErr := r.store.SetActive(c.SessionID, true); persistErr != nil {
				cancel()
				_ = s.adapter.Close()
				r.fail(persistErr)
				return persistErr
			}
			r.mu.Lock()
			s.caps = caps
			r.negotiated[profile.ID] = caps
			r.mu.Unlock()
			if err = r.emit(c.SessionID, "native_session", "", map[string]any{"nativeSessionId": native}); err == nil {
				err = r.emit(c.SessionID, "capabilities", "", map[string]any{"prompt": s.caps.Prompt, "interrupt": s.caps.Interrupt, "permissions": s.caps.Permissions, "resume": s.caps.Resume, "steer": s.caps.Steer})
			}
			if err == nil {
				err = r.emit(c.SessionID, "status", "", map[string]any{"status": "idle"})
			}
			if err == nil {
				r.mu.Lock()
				s.nativeSessionID = native
				s.lastActive = time.Now()
				s.ready = true
				r.mu.Unlock()
			}
		}
	}
	if err != nil {
		r.mu.Lock()
		err = accountError(err, s.lastErrorEvent, false)
		r.mu.Unlock()
		cancel()
		if s.adapter != nil {
			_ = s.adapter.Close()
		}
		r.mu.Lock()
		delete(r.sessions, c.SessionID)
		r.mu.Unlock()
		return err
	}
	r.reportModelFallback(c.SessionID, s, confirmed)
	r.collectSessionCatalog(c.SessionID, s)
	return nil
}
func (r *Runtime) session(id string) (*ownedSession, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.sessions[id]
	if s == nil || s.closed || !s.ready {
		return nil, errors.New("session is not owned by this Node instance; resume native history in a new supported session")
	}
	return s, nil
}
func (r *Runtime) prompt(c Command) error {
	future, err := r.beginPrompt(c)
	if err != nil {
		return err
	}
	return <-future
}
func (r *Runtime) beginPrompt(c Command) (<-chan error, error) {
	return r.beginPromptWithConfig(c, nil)
}

func (r *Runtime) beginPromptWithConfig(c Command, confirmed *NativeConfigResult) (<-chan error, error) {
	if err := payloadKeys(c.Payload, "text", "modelId", "skillIds", "cloudSkills", "configOptions", "controllerMessage", "autoApprove", "attachments", "fileReferences", "caseExecution", "caseId"); err != nil {
		return nil, err
	}
	if value, ok := c.Payload["autoApprove"]; ok {
		if _, ok := value.(bool); !ok {
			return nil, errors.New("autoApprove must be a boolean")
		}
	}
	attachments, err := decodeAttachments(c.Payload["attachments"])
	if err != nil {
		return nil, err
	}
	cloudSkills, err := decodeCloudSkills(c.Payload["cloudSkills"])
	if err != nil {
		return nil, err
	}
	fileReferences, err := decodeFileReferences(c.Payload["fileReferences"])
	if err != nil {
		return nil, err
	}
	text, ok := c.Payload["text"].(string)
	if !ok || strings.TrimSpace(text) == "" && len(attachments) == 0 || !utf8.ValidString(text) || utf8.RuneCountInString(text) > 600000 {
		return nil, errors.New("message must contain 1..600000 UTF-8 characters")
	}
	modelID := stringValue(c.Payload, "modelId")
	if raw, exists := c.Payload["modelId"]; exists {
		if _, ok := raw.(string); !ok {
			return nil, errors.New("modelId must be a string")
		}
	}
	if err := validateModelID(modelID); err != nil {
		return nil, err
	}
	skillIDs, err := decodeSkillIDs(c.Payload["skillIds"])
	if err != nil {
		return nil, err
	}
	configOptions, err := decodeConfigOptions(c.Payload["configOptions"])
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	s := r.sessions[c.SessionID]
	if s == nil || s.closed || !s.ready {
		r.mu.Unlock()
		return nil, errors.New("session is not owned by this Node instance; resume native history in a new supported session")
	}
	if x, err := executionOf(c); err != nil || x.CaseID != "" && x != s.execution {
		r.mu.Unlock()
		return nil, errors.New("stale Case execution")
	}
	if id, err := commandCaseID(c); err != nil || id != "" && id != s.caseID {
		r.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return nil, errors.New("message caseId must match the open session")
	}
	if r.updating {
		r.mu.Unlock()
		return nil, errors.New("Node is restarting for an update")
	}
	var promptInput PromptInput
	prepare := func() error {
		if enabled, ok := c.Payload["autoApprove"].(bool); ok {
			if _, _, err := s.setAutoApprove(r.ctx, enabled); err != nil {
				return err
			}
		}
		staged, err := r.stageAttachments(s.ctx, c, attachments)
		if err != nil {
			return err
		}
		stagedSkills, err := r.stageCloudSkills(s.ctx, c, cloudSkills)
		if err != nil {
			return err
		}
		promptText := formatCloudSkillsPrompt(text, stagedSkills)
		if s.workspaceGrounding != "" {
			promptText = s.workspaceGrounding + "\n\n" + promptText
		}
		if !boolValue(c.Payload, "controllerMessage") {
			var data map[string]any
			if len(attachments) > 0 {
				data = map[string]any{"attachments": attachments}
			}
			if err := r.emit(c.SessionID, "user_message", text, data); err != nil {
				return err
			}
		}
		promptInput = PromptInput{Text: promptText, ModelID: modelID, SkillIDs: skillIDs, ConfigOptions: configOptions, Attachments: staged, FileReferences: fileReferences}
		return nil
	}
	steerer, canSteer := s.adapter.(steerableAdapter)
	steering := c.Type == "steer" && s.busy && canSteer
	if steering {
		finished := s.turnFinished
		r.mu.Unlock()
		if err := prepare(); err != nil {
			return nil, err
		}
		if err := steerer.Steer(s.ctx, promptInput); err == nil {
			done := make(chan error)
			close(done)
			return done, nil
		} else if !errors.Is(err, errNoActiveNativeTurn) {
			return nil, err
		}
		// Native completion can precede the runtime's archive and idle event.
		select {
		case <-finished:
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		}
		r.mu.Lock()
		if s.closed || r.sessions[c.SessionID] != s || r.updating {
			r.mu.Unlock()
			return nil, errors.New("session is no longer available")
		}
	}
	if s.busy {
		r.mu.Unlock()
		return nil, errors.New("one prompt is already running; interrupt or wait before sending another")
	}
	turnCtx, turnCancel := context.WithCancel(s.ctx)
	s.turnCtx, s.turnCancel = turnCtx, turnCancel
	s.busy = true
	finished := make(chan struct{})
	s.turnFinished = finished
	s.turnHadProgress, s.lastErrorEvent = false, ""
	s.lastActive = time.Now()
	r.mu.Unlock()
	finish := func(err error) error {
		turnCancel()
		if archiveErr := r.persistSessionArchive(c.SessionID, s); archiveErr != nil {
			_ = r.emit(c.SessionID, "notice", "平台会话归档暂未成功，当前 Worker 将保留原生数据并在休眠时重试。", map[string]any{"kind": "platform_archive_failed"})
		}
		r.mu.Lock()
		err = accountError(err, s.lastErrorEvent, s.turnHadProgress)
		var classified *accountTurnError
		if errors.As(err, &classified) {
			s.lastErrorEvent = classified.info.Message
		} else if err == nil {
			s.lastErrorEvent = ""
		}
		s.busy = false
		s.turnFinished = nil
		s.turnCtx, s.turnCancel = nil, nil
		s.lastActive = time.Now()
		closed := s.closed || s.processExited
		r.mu.Unlock()
		if !closed && classifyAccountFailure(err, "", false) == nil {
			_ = r.emit(c.SessionID, "status", "", map[string]any{"status": "idle"})
		}
		close(finished)
		return err
	}
	if !steering {
		if err := prepare(); err != nil {
			return nil, finish(err)
		}
	}
	if err := r.emit(c.SessionID, "status", "", map[string]any{"status": "running"}); err != nil {
		return nil, finish(err)
	}
	var future <-chan error
	if advanced, ok := s.adapter.(promptInputAdapter); ok {
		future, err = advanced.StartInput(s.ctx, promptInput)
	} else if len(promptInput.Attachments) > 0 || len(fileReferences) > 0 {
		err = errors.New("Harness does not support attachment or file reference inputs")
	} else if configOptions != nil {
		if advanced, ok := s.adapter.(configuredMessageAdapter); ok {
			future, err = advanced.StartConfiguredMessage(s.ctx, promptInput.Text, modelID, skillIDs, configOptions)
		} else {
			err = errors.New("Harness does not support native configuration inputs")
		}
	} else if modelID != "" || len(skillIDs) > 0 {
		if advanced, ok := s.adapter.(advancedAdapter); ok {
			future, err = advanced.StartMessage(s.ctx, promptInput.Text, modelID, skillIDs)
		} else {
			err = errors.New("Harness does not support selected model or skill inputs")
		}
	} else {
		future, err = s.adapter.StartPrompt(s.ctx, promptInput.Text)
	}
	if err == nil {
		s.workspaceGrounding = ""
	}
	recordFallback := func() bool {
		if r.reportModelFallback(c.SessionID, s, confirmed) {
			r.collectSessionCatalog(c.SessionID, s)
			return true
		}
		return false
	}
	fallbackUsed := recordFallback()
	retry := func(cause error) (<-chan error, error) {
		adapter, ok := s.adapter.(defaultModelRetry)
		if !ok || fallbackUsed || !modelUnavailable(cause) {
			return nil, cause
		}
		r.mu.Lock()
		allowed := !s.turnHadProgress && !s.closed && !s.processExited && classifyAccountFailure(errors.New(s.lastErrorEvent), "", false) == nil
		r.mu.Unlock()
		if !allowed {
			return nil, cause
		}
		if err := turnCtx.Err(); err != nil {
			return nil, err
		}
		fallbackUsed = true
		next, err := adapter.retryDefaultInput(turnCtx, promptInput)
		if err == nil {
			recordFallback()
		}
		return next, err
	}
	if err != nil && !modelUnavailable(err) {
		var configurationError *nativeConfigurationError
		if errors.As(err, &configurationError) && configurationError.Result.State == "unknown" {
			err = r.retireUnknownConfiguration(c.SessionID, s, err)
		}
		return nil, finish(err)
	}
	done := make(chan error, 1)
	go func() {
		if err == nil {
			err = <-future
		}
		if modelUnavailable(err) {
			var again <-chan error
			again, err = retry(err)
			if err == nil && again != nil {
				err = <-again
			}
		}
		var configurationError *nativeConfigurationError
		if errors.As(err, &configurationError) && configurationError.Result.State == "unknown" {
			err = r.retireUnknownConfiguration(c.SessionID, s, err)
		}
		done <- finish(err)
	}()
	return done, nil
}
func (r *Runtime) emit(sessionID, kind, text string, data map[string]any) error {
	r.mu.Lock()
	if s := r.sessions[sessionID]; s != nil {
		// Exit diagnostics reach the command future after the wire drains stderr.
		// Defer the generic terminal projection until those diagnostics are classified.
		if kind == "error" && strings.Contains(strings.ToLower(text), "process exited") && (s.busy || !s.ready) {
			s.processExited = true
			r.mu.Unlock()
			return nil
		}
		if kind == "status" && stringValue(data, "status") == "interrupted" && (s.busy || !s.ready) && s.processExited {
			r.mu.Unlock()
			return nil
		}
		if s.busy && (kind == "assistant_delta" || kind == "assistant_message" || kind == "tool_call" || kind == "tool_result" || kind == "permission_request" || kind == "permission_resolved") {
			s.turnHadProgress = true
		}
		if kind == "error" && (classifyAccountFailure(errors.New(s.lastErrorEvent), "", false) == nil || classifyAccountFailure(errors.New(text), "", false) != nil) {
			s.lastErrorEvent = text
		}
		// Keep terminal account failures in the command receipt so the Controller
		// can switch accounts before publishing a terminal session state.
		if (kind == "error" || kind == "status" && stringValue(data, "status") == "interrupted") && classifyAccountFailure(errors.New(s.lastErrorEvent), "", false) != nil {
			r.mu.Unlock()
			return nil
		}
	}
	r.mu.Unlock()
	if kind == "status" && (stringValue(data, "status") == "interrupted" || stringValue(data, "status") == "closed") {
		if err := r.store.SetActive(sessionID, false); err != nil {
			r.fail(err)
			return err
		}
		r.mu.Lock()
		if s := r.sessions[sessionID]; s != nil {
			s.closed = true
			delete(r.sessions, sessionID)
		}
		r.mu.Unlock()
	}
	id, _ := r.store.Credentials()
	text = strings.ReplaceAll(strings.ToValidUTF8(text, "\uFFFD"), "\x00", "")
	if utf8.RuneCountInString(text) > 100000 {
		runes := []rune(text)
		for len(runes) > 100000 {
			if err := r.emit(sessionID, kind, string(runes[:100000]), data); err != nil {
				return err
			}
			runes = runes[100000:]
		}
		text = string(runes)
	}
	if kind == "permission_request" {
		data = maps.Clone(data)
		for _, key := range []string{"details", "toolCall", "params"} {
			if value, ok := data[key]; ok {
				raw, err := json.Marshal(value)
				if err != nil {
					return err
				}
				if len(raw) > 60000 {
					data[key] = truncatedDetails(raw)
					data["truncated"] = true
				}
			}
		}
	}
	if kind == "tool_call" || kind == "tool_result" || kind == "notice" {
		if raw, err := json.Marshal(data); err != nil {
			return err
		} else if len(raw) > 100000 {
			data = truncateEventData(data, raw)
		}
	}
	event := Event{EventID: randomID(), Type: kind, Text: text, Data: data, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	err := r.store.Queue("/machines/"+id+"/sessions/"+sessionID+"/events", map[string]any{"events": []Event{event}})
	if err != nil {
		r.fail(err)
	}
	return err
}

func truncatedDetails(raw []byte) string {
	details := strings.ToValidUTF8(string(raw[:min(len(raw), 60000)]), "")
	// Account for escaping the JSON prefix again inside the details string.
	for len(details) > 0 {
		encoded, _ := json.Marshal(details)
		if len(encoded) <= 60002 {
			break
		}
		excess := len(encoded) - 60002
		// Keep at least half the prefix per step, then recheck the encoded size.
		cut := max(len(details)-excess, len(details)/2)
		details = strings.ToValidUTF8(details[:cut], "")
	}
	return details
}

func truncateEventData(data map[string]any, raw []byte) map[string]any {
	truncated := map[string]any{"truncated": true, "details": truncatedDetails(raw)}
	for _, key := range []string{
		"toolCallId", "id", "parentToolCallId", "turnId", "turn_id", "type",
		"toolName", "name", "tool", "title", "status", "sessionUpdate",
		"isError", "exitCode", "durationMs",
	} {
		value := data[key]
		switch value := value.(type) {
		case string:
			if len(value) > 512 {
				continue
			}
		case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
		default:
			continue
		}
		// Bound serialized scalars too, including escaped strings and json.Number.
		if scalar, err := json.Marshal(value); err == nil && len(scalar) <= 512 {
			truncated[key] = value
		}
	}
	if _, exists := data["isError"]; !exists {
		if result, ok := data["result"].(map[string]any); ok && result["isError"] == true {
			truncated["isError"] = true
		}
	}
	return truncated
}

func (r *Runtime) fail(err error) {
	select {
	case r.fatal <- err:
	default:
	}
}
func (r *Runtime) shutdown() {
	r.mu.Lock()
	sessions := r.sessions
	r.sessions = map[string]*ownedSession{}
	adapters := []Adapter{}
	for _, s := range sessions {
		s.closed = true
		s.cancel()
		if s.adapter != nil {
			adapters = append(adapters, s.adapter)
		}
	}
	r.mu.Unlock()
	for _, adapter := range adapters {
		_ = adapter.Close()
	}
}

func (s *ownedSession) setAutoApprove(ctx context.Context, enabled bool) (int, int, error) {
	s.autoApprove = enabled
	if aa, ok := s.adapter.(autoApproveAdapter); ok {
		return aa.SetAutoApprove(ctx, enabled)
	}
	return 0, 0, nil
}
