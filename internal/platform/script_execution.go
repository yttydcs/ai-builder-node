package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const scriptLogLimit = 4 << 20
const scriptLogTrailer = "[log truncated at 4 MiB]"

type scriptLaunch struct {
	CaseExecution   *caseExecution `json:"caseExecution,omitempty"`
	CandidateCommit string         `json:"candidateCommit,omitempty"`

	GitBootstrapProxy bool                     `json:"gitBootstrapProxy,omitempty"`
	RunID             string                   `json:"runId"`
	ProjectID         string                   `json:"projectId"`
	Runtime           string                   `json:"runtime"`
	ExecMode          string                   `json:"execMode"`
	Code              string                   `json:"code"`
	Branch            string                   `json:"branch"`
	Deadline          time.Time                `json:"deadline"`
	TimeoutSeconds    int                      `json:"timeoutSeconds"`
	Cwd               string                   `json:"cwd"`
	LocationMode      string                   `json:"locationMode"`
	RepoManifest      *repoManifest            `json:"repoManifest"`
	GitCredential     gitCredential            `json:"gitCredential"`
	GitCredentials    map[string]gitCredential `json:"gitCredentials"`
	Env               map[string]string        `json:"env"`
	Secrets           []string                 `json:"secrets"`
	SessionToken      string                   `json:"sessionToken"`
	RuntimeEndpoint   string                   `json:"runtimeEndpoint"`
	Input             json.RawMessage          `json:"input"`
	HopCount          int                      `json:"hopCount"`
	Canceled          bool                     `json:"canceled"`
	CancelReason      string                   `json:"cancelReason"`
}

type scriptRunEvent struct {
	InstanceID   string          `json:"instanceId"`
	Seq          int             `json:"seq"`
	Type         string          `json:"type"`
	Stream       string          `json:"stream,omitempty"`
	Chunk        string          `json:"chunk,omitempty"`
	Status       string          `json:"status,omitempty"`
	ExitCode     *int            `json:"exitCode,omitempty"`
	ErrorMessage string          `json:"errorMessage,omitempty"`
	CommitSHA    string          `json:"commitSha,omitempty"`
	Progress     json.RawMessage `json:"progress,omitempty"`
}

type scriptReporter struct {
	store          *Store
	path, instance string
	seq            int
	mu             sync.Mutex
	logs           []scriptRunEvent
	bytes          int
	truncated      bool
	progressErr    error
}

func (p *scriptReporter) emit(event scriptRunEvent) error {
	p.seq++
	event.Seq, event.InstanceID = p.seq, p.instance
	return p.store.Queue(p.path, event)
}

func (p *scriptReporter) appendLog(stream string, text []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.truncated || len(text) == 0 {
		return
	}
	available := scriptLogLimit - len(scriptLogTrailer) - p.bytes
	write := len(text)
	if write > available {
		write = max(0, available)
		for write > 0 && !utf8.RuneStart(text[write]) {
			write--
		}
	}
	rest := text[:write]
	for len(rest) > 0 {
		n := min(len(rest), 16<<10)
		if n < len(rest) {
			for !utf8.RuneStart(rest[n]) {
				n--
			}
		}
		if last := len(p.logs) - 1; last >= 0 && p.logs[last].Stream == stream && len(p.logs[last].Chunk)+n <= 16<<10 {
			p.logs[last].Chunk += string(rest[:n])
		} else {
			p.logs = append(p.logs, scriptRunEvent{Type: "log", Stream: stream, Chunk: string(rest[:n])})
		}
		rest = rest[n:]
	}
	p.bytes += write
	if write < len(text) {
		p.truncated = true
		p.logs = append(p.logs, scriptRunEvent{Type: "log", Stream: "system", Chunk: scriptLogTrailer})
	}
}

func (p *scriptReporter) flush() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.flushLocked()
}

func (p *scriptReporter) flushLocked() error {
	if p.progressErr != nil {
		return p.progressErr
	}
	for _, chunk := range p.logs {
		if err := p.emit(chunk); err != nil {
			return err
		}
	}
	p.logs = nil
	return nil
}

func (p *scriptReporter) progress(raw json.RawMessage) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.progressErr = p.flushLocked(); p.progressErr == nil {
		p.progressErr = p.emit(scriptRunEvent{Type: "progress", Progress: raw})
	}
}

type scriptRedactor struct {
	prefixes map[byte][]string
	pending  []byte
	write    func([]byte)
}

func newScriptRedactor(secrets []string, write func([]byte)) *scriptRedactor {
	p := &scriptRedactor{prefixes: map[byte][]string{}, write: write}
	sorted := slices.Clone(secrets)
	slices.SortFunc(sorted, func(a, b string) int { return len(b) - len(a) })
	for _, secret := range sorted {
		if secret != "" {
			p.prefixes[secret[0]] = append(p.prefixes[secret[0]], secret)
		}
	}
	return p
}

func (p *scriptRedactor) Write(raw []byte) (int, error) {
	p.pending = append(p.pending, raw...)
	p.drain(false)
	return len(raw), nil
}

func (p *scriptRedactor) drain(final bool) {
	var out []byte
	remaining := p.pending
consume:
	for len(remaining) > 0 {
		for _, secret := range p.prefixes[remaining[0]] {
			if bytes.HasPrefix(remaining, []byte(secret)) {
				out = append(out, "[redacted]"...)
				remaining = remaining[len(secret):]
				continue consume
			}
			if !final && len(remaining) < len(secret) && bytes.HasPrefix([]byte(secret), remaining) {
				break consume
			}
		}
		if !final && !utf8.FullRune(remaining) {
			break
		}
		r, n := utf8.DecodeRune(remaining)
		if r == 0 {
			r = utf8.RuneError
		}
		out = utf8.AppendRune(out, r)
		remaining = remaining[n:]
	}
	p.pending = append(p.pending[:0], remaining...)
	if len(out) > 0 {
		p.write(out)
	}
}

func scriptErrorText(err error, secrets []string) string {
	if err == nil {
		return ""
	}
	var buffer bytes.Buffer
	d := newScriptRedactor(secrets, func(chunk []byte) { _, _ = buffer.Write(chunk) })
	_, _ = d.Write([]byte(err.Error()))
	d.drain(true)
	return shortText(buffer.String(), 2048)
}

func scriptEventPath(machine, id string) string {
	return "/machines/" + machine + "/script-runs/" + id + "/events"
}

func (r *Runtime) dispatchScript(c Command) error {
	id := stringValue(c.Payload, "runId")
	if !aibScriptID(id, "srun_") || c.ID != id+strings.TrimPrefix(c.Type, "script") {
		return errors.New("invalid script command identity")
	}
	reporter := &scriptReporter{store: r.store, path: scriptEventPath(c.MachineID, id), instance: r.instance}
	r.mu.Lock()
	if c.Type == "script_cancel" {
		stop := r.scriptRuns[id]
		r.mu.Unlock()
		if stop != nil {
			stop()
		} else if err := reporter.emit(scriptRunEvent{Type: "finished", Status: "canceled"}); err != nil {
			return err
		}
		return r.store.Complete(c, map[string]any{"ok": true})
	}
	if r.updating || len(r.sessions)+len(r.scriptRuns) >= r.store.MachineSettings(r.cfg.Capacity).Capacity {
		message := "Node execution capacity is full."
		if r.updating {
			message = "Node is restarting for an update."
		}
		r.mu.Unlock()
		if err := reporter.emit(scriptRunEvent{Type: "finished", Status: "failed", ErrorMessage: message}); err != nil {
			return err
		}
		return r.store.Complete(c, map[string]any{"ok": true})
	}
	ctx, stop := context.WithCancel(r.ctx)
	if r.scriptRuns == nil {
		r.scriptRuns = map[string]context.CancelFunc{}
	}
	r.scriptRuns[id] = stop
	r.mu.Unlock()
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer stop()
		report, reportErr := r.executeScript(ctx, c, id, reporter)
		if reportErr != nil {
			// Ownership or durable reporting failed. Keep the Controller's
			// reservation until it receives a confirmed exit.
			r.fail(reportErr)
			return
		}
		r.mu.Lock()
		delete(r.scriptRuns, id)
		r.mu.Unlock()
		if err := reporter.emit(report); err != nil {
			r.fail(err)
			return
		}
		if err := r.store.Complete(c, map[string]any{"ok": true}); err != nil {
			r.fail(err)
		}
	}()
	return nil
}

func (r *Runtime) executeScript(ctx context.Context, c Command, id string, p *scriptReporter) (finished scriptRunEvent, resultErr error) {
	finished = scriptRunEvent{Type: "finished", Status: "failed"}
	_, credential := r.store.Credentials()
	path := "/machines/" + c.MachineID + "/script-runs/" + id + "/payload"
	var launch scriptLaunch
	if err := r.client.request(ctx, http.MethodGet, path, credential, nil, &launch); err != nil {
		if ctx.Err() != nil {
			finished.Status = "canceled"
		} else {
			finished.ErrorMessage = shortText(err.Error(), 2048)
		}
		return finished, nil
	}
	if launch.Canceled {
		finished.Status = "canceled"
		if launch.CancelReason == "timed_out" {
			finished.Status = "timed_out"
		}
		return finished, nil
	}
	x, executionErr := executionOf(c)
	if executionErr != nil || launch.CaseExecution == nil && x.CaseID != "" || launch.CaseExecution != nil && (*launch.CaseExecution != x || x.CaseID == "") {
		finished.ErrorMessage = "Case execution does not match script command."
		return finished, nil
	}
	if launch.RunID != id || !strings.HasPrefix(launch.SessionToken, "asrun_"+id+".") || launch.TimeoutSeconds < 1 ||
		launch.TimeoutSeconds > 86400 || launch.Deadline.IsZero() || launch.ExecMode != "inline" && launch.ExecMode != "repo" {
		finished.ErrorMessage = "Controller supplied invalid script launch metadata."
		return finished, nil
	}
	if launch.RuntimeEndpoint == "" {
		launch.RuntimeEndpoint = r.cfg.ControllerURL
	}
	if err := aibEndpoint(launch.RuntimeEndpoint); err != nil {
		finished.ErrorMessage = "Controller supplied an invalid script runtime endpoint."
		return finished, nil
	}
	deadline := time.Now().Add(time.Duration(launch.TimeoutSeconds) * time.Second)
	if launch.Deadline.Before(deadline) {
		deadline = launch.Deadline
	}
	runCtx, stop := context.WithDeadline(ctx, deadline)
	defer stop()
	secrets := append(slices.Clone(launch.Secrets), launch.SessionToken, launch.GitCredential.Secret)
	if credential != "" {
		secrets = append(secrets, credential)
	}
	for _, cred := range launch.GitCredentials {
		if cred.Secret != "" {
			secrets = append(secrets, cred.Secret)
		}
	}
	statusForContext := func() {
		switch runCtx.Err() {
		case context.DeadlineExceeded:
			finished.Status = "timed_out"
		case context.Canceled:
			finished.Status = "canceled"
		}
	}
	fail := func(err error) (scriptRunEvent, error) {
		statusForContext()
		finished.ErrorMessage = scriptErrorText(err, secrets)
		return finished, nil
	}
	if err := runCtx.Err(); err != nil {
		return fail(err)
	}
	base := filepath.Join(filepath.Dir(r.store.path), ".script-runs")
	if err := syncCheckPath(base); err != nil {
		return fail(err)
	}
	if err := os.MkdirAll(base, 0700); err != nil {
		return fail(err)
	}
	private := filepath.Join(base, id)
	if err := os.Mkdir(private, 0700); err != nil {
		return fail(err)
	}
	safeToRemove := true

	cwd := private
	cleanup := func() error { return nil }
	defer func() {
		if safeToRemove {
			if err := errors.Join(cleanup(), removeScriptDirectory(private)); err != nil {
				if finished.Status == "succeeded" {
					finished.Status = "failed"
				}
				text := scriptErrorText(err, secrets)
				finished.ErrorMessage = shortText(strings.TrimSpace(finished.ErrorMessage+" "+text), 2048)
			}
		}
	}()
	if launch.CaseExecution != nil && launch.CandidateCommit != "" {
		var err error
		cwd, err = AllowedDirectory(r.cfg.Roots, launch.Cwd)
		if err != nil {
			return fail(err)
		}
		release, err := r.lockAttachedScript(runCtx, cwd)
		if err != nil {
			return fail(err)
		}
		defer release()
		finished.CommitSHA, err = cleanHead(runCtx, cwd, "aib/case-"+x.CaseID)
		if err != nil {
			return fail(err)
		}
		if finished.CommitSHA != launch.CandidateCommit {
			return fail(errors.New("Case script candidate changed"))
		}
	} else if launch.ExecMode == "repo" {
		var err error
		cwd, finished.CommitSHA, cleanup, err = r.prepareScriptRepo(runCtx, launch)
		if err != nil {
			cleanup = func() error { return nil }
			return fail(err)
		}
	}
	program, args, filename, err := scriptInterpreter(launch.Runtime)
	if err != nil {
		return fail(err)
	}
	scriptFile := filepath.Join(private, filename)
	if err = writePrivateScriptFile(scriptFile, []byte(launch.Code)); err != nil {
		return fail(err)
	}
	var eventPath string
	input := launch.Input
	if len(input) > 0 && !bytes.Equal(bytes.TrimSpace(input), []byte("null")) {
		eventPath = filepath.Join(private, "event.json")
		if err = writePrivateScriptFile(eventPath, input); err != nil {
			return fail(err)
		}
	} else {
		input = nil
	}
	cmd, err := newHarnessCommand(program, append(args, scriptFile))
	if err != nil {
		return fail(err)
	}
	cmd.Dir = cwd
	cmd.Env, err = r.scriptProcessEnv(launch, eventPath, private)
	if err != nil {
		return fail(err)
	}
	if len(input) > 0 {
		cmd.Stdin = bytes.NewReader(input)
	}
	configureProcess(cmd)
	out, outWrite, err := os.Pipe()
	if err != nil {
		return fail(err)
	}
	defer out.Close()
	defer outWrite.Close()
	stderr, errWrite, err := os.Pipe()
	if err != nil {
		return fail(err)
	}
	defer stderr.Close()
	defer errWrite.Close()
	cmd.Stdout, cmd.Stderr = outWrite, errWrite
	if err = runCtx.Err(); err != nil {
		return fail(err)
	}
	if err = cmd.Start(); err != nil {
		return fail(err)
	}
	if err = registerOwnedProcess(cmd); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return fail(err)
	}
	_ = outWrite.Close()
	_ = errWrite.Close()
	processExited := make(chan error, 1)
	go func() { processExited <- cmd.Wait() }()
	reportErr := p.emit(scriptRunEvent{Type: "started", CommitSHA: finished.CommitSHA})
	var reads sync.WaitGroup
	for stream, reader := range map[string]*os.File{"stdout": out, "stderr": stderr} {
		reads.Go(func() {
			log := func(chunk []byte) { p.appendLog(stream, chunk) }
			write, finish := log, func() {}
			if stream == "stdout" {
				lines := scriptProgressLines{log: log, report: p.progress, secrets: secrets}
				write, finish = lines.write, lines.finish
			}
			redactor := newScriptRedactor(secrets, write)
			_, _ = io.Copy(redactor, reader)
			redactor.drain(true)
			finish()
		})
	}
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var exitErr error
	cancelled := false
running:
	for reportErr == nil {
		select {
		case exitErr = <-processExited:
			break running
		case <-runCtx.Done():
			cancelled = true
			break running
		case <-tick.C:
			reportErr = p.flush()
		}
	}
	if cancelled || reportErr != nil {
		if err := killOwnedProcess(cmd); err != nil {
			safeToRemove = false
			return finished, fmt.Errorf("terminate script process group: %w", err)
		}
		exitErr = <-processExited
	}
	if err := confirmScriptTreeExit(cmd); err != nil {
		safeToRemove = false
		return finished, err
	}
	reads.Wait()
	if reportErr != nil {
		return finished, reportErr
	}
	if err = p.flush(); err != nil {
		return finished, err
	}
	exitCode := cmd.ProcessState.ExitCode()
	finished.ExitCode = &exitCode
	if cancelled {
		statusForContext()
	} else if exitErr == nil {
		if x.CaseID != "" && launch.CandidateCommit != "" {
			head, checkErr := cleanHead(runCtx, cwd, "aib/case-"+x.CaseID)
			if checkErr != nil || head != launch.CandidateCommit {
				finished.ExitCode = nil
				finished.ErrorMessage = "Case script changed the pinned checkout."
				return finished, nil
			}
		}
		finished.Status = "succeeded"
	} else {
		finished.ErrorMessage = scriptErrorText(exitErr, secrets)
	}

	return finished, nil
}

func removeScriptDirectory(path string) error {
	if err := syncCheckPath(path); err != nil {
		return err
	}
	return os.RemoveAll(path)
}

func writePrivateScriptFile(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if err = protectPrivateFile(path); err != nil {
		return errors.Join(err, file.Close())
	}
	_, err = file.Write(data)
	return errors.Join(err, file.Close())
}

func scriptInterpreter(kind string) (string, []string, string, error) {
	var names, args []string
	var file string
	switch kind {
	case "python":
		names, file = []string{"python3", "python"}, "run.py"
		if runtime.GOOS == "windows" {
			names = []string{"python", "python3"}
		}
		args = []string{"-u"}
	case "node":
		names, file = []string{"node"}, "run.mjs"
	case "shell":
		names, file = []string{"sh"}, "run.sh"
		if runtime.GOOS == "windows" {
			names, file = []string{"pwsh", "powershell.exe"}, "run.ps1"
			args = []string{"-NoProfile", "-NonInteractive", "-File"}
		}
	default:
		return "", nil, "", errors.New("Unsupported hosted script runtime.")
	}
	for _, name := range names {
		if full, err := exec.LookPath(name); err == nil {
			return full, args, file, nil
		}
	}
	return "", nil, "", fmt.Errorf("The %s runtime is unavailable on this Node.", kind)
}

func (r *Runtime) scriptProcessEnv(in scriptLaunch, eventPath, private string) ([]string, error) {
	env := map[string]string{}
	for _, entry := range os.Environ() {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		switch strings.ToUpper(key) {
		case "PATH", "HOME", "USERPROFILE", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "TEMP", "TMP", "TMPDIR", "LANG", "LC_ALL", "SSL_CERT_FILE", "SSL_CERT_DIR":
			env[strings.ToUpper(key)] = value
		}
	}
	for key, value := range in.Env {
		upper := strings.ToUpper(key)
		if !strings.HasPrefix(upper, "AIB_") && !strings.HasPrefix(upper, "AI_BUILDER_") {
			if runtime.GOOS == "windows" {
				key = upper
			}
			env[key] = value
		}
	}
	if runtime.GOOS == "windows" {
		for _, key := range []string{"LOCALAPPDATA", "APPDATA", "GOCACHE", "GOPATH", "GOMODCACHE"} {
			if env[key] != "" {
				continue
			}
			dir := filepath.Join(private, "cache", key)
			if err := os.MkdirAll(dir, 0700); err != nil {
				return nil, fmt.Errorf("initialize script %s: %w", key, err)
			}
			env[key] = dir
		}
	}
	env["AIB_RUN_ID"], env["AIB_SCRIPT_RUN_ID"] = in.RunID, in.RunID
	env["AIB_EVENT_HOP"], env["AIB_PROJECT_ID"] = strconv.Itoa(in.HopCount), in.ProjectID
	env["AIB_SESSION_TOKEN"], env["AIB_RUNTIME_ENDPOINT"], env["AIB_CLI_PATH"] = in.SessionToken, in.RuntimeEndpoint, r.aibPath
	if r.aibPath != "" {
		env["PATH"] = filepath.Dir(r.aibPath) + string(os.PathListSeparator) + env["PATH"]
	}
	if eventPath != "" {
		env["AIB_EVENT_FILE"] = eventPath
	}
	result := make([]string, 0, len(env))
	for key, value := range env {
		result = append(result, key+"="+value)
	}
	return result, nil
}
