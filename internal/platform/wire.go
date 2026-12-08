package platform

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type wireResponse struct {
	result map[string]any
	err    error
}
type Wire struct {
	cmd          *exec.Cmd
	in           io.WriteCloser
	writeMu      sync.Mutex
	mu           sync.Mutex
	pending      map[string]chan wireResponse
	next         atomic.Int64
	done         chan struct{}
	exitErr      error
	closeOnce    sync.Once
	diagnosticMu sync.Mutex
	diagnostic   string
	secrets      []string
}

func StartWire(profile HarnessConfig, cwd string, onMessage func(map[string]any), onExit func(error)) (*Wire, error) {
	managedEnv := map[string]string{}
	if profile.accountEnv != nil {
		var err error
		managedEnv, err = profile.accountEnv()
		if err != nil {
			return nil, fmt.Errorf("load managed account environment: %w", err)
		}
	}
	if managedEnv == nil {
		managedEnv = map[string]string{}
	}
	for key, value := range profile.runtimeEnv {
		managedEnv[key] = value
	}
	var relay *gitLoopback
	started := false
	if profile.gitRelay != nil {
		var err error
		relay, err = profile.gitRelay.start()
		if err != nil {
			return nil, fmt.Errorf("start the session runtime relay: %w", err)
		}
		defer func() {
			if !started {
				relay.close()
			}
		}()
		delete(managedEnv, "AIB_SESSION_TOKEN")
		managedEnv["AIB_RUNTIME_ENDPOINT"], managedEnv["AIB_RUNTIME_RELAY_KEY"] = relay.origin, relay.apiKey
		gitOrigin := relay.origin + "/git/" + relay.key + "/"
		if len(profile.gitRelay.hosts) > 0 {
			if err := gitRewrite(managedEnv, "http."+gitOrigin+".proxy", "", true); err != nil {
				return nil, err
			}
		}
		for _, host := range profile.gitRelay.hosts {
			prefix := gitOrigin + host + "/"
			if err := gitRewrite(managedEnv, "url."+prefix+".insteadOf", "https://"+host+"/", true); err != nil {
				return nil, err
			}
		}
	}
	if accountVendor(profile) == "antigravity" && headlessAntigravityForceFileStorage() &&
		managedEnv["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"] == "" {
		managedEnv["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"] = "1"
	}
	cmd, err := newHarnessCommand(profile.Command, profile.Args)
	if err != nil {
		return nil, err
	}
	cmd.Dir = cwd
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		overridden := false
		for managedKey := range managedEnv {
			if strings.EqualFold(key, managedKey) {
				overridden = true
				break
			}
		}
		if !overridden && !strings.HasPrefix(strings.ToUpper(key), "AI_BUILDER_") && !strings.HasPrefix(strings.ToUpper(key), "AIB_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	for key, value := range managedEnv {
		if key == "AIB_PROJECT_ID" && value == "" {
			continue
		}
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	configureProcess(cmd)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		return nil, fmt.Errorf("start configured Harness: %w", err)
	}
	if err = registerOwnedProcess(cmd); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, fmt.Errorf("establish owned Harness process boundary: %w", err)
	}
	w := &Wire{cmd: cmd, in: in, pending: map[string]chan wireResponse{}, done: make(chan struct{})}
	if relay != nil {
		w.secrets = append(w.secrets, relay.key)
	}
	for key, value := range managedEnv {
		if value != "" && key != "AGY_ADC_AUTH" && key != "AGY_CLI_FORCE_FILE_TOKEN_STORAGE" && key != "PATH" && (!strings.HasPrefix(key, "AIB_") || key == "AIB_SESSION_TOKEN" || key == "AIB_RUNTIME_RELAY_KEY") {
			w.secrets = append(w.secrets, value)
		}
	}
	for _, entry := range os.Environ() {
		k, v, _ := strings.Cut(entry, "=")
		k = strings.ToUpper(k)
		if len(v) >= 6 && (strings.Contains(k, "TOKEN") || strings.Contains(k, "SECRET") || strings.Contains(k, "PASSWORD") || strings.Contains(k, "API_KEY")) {
			w.secrets = append(w.secrets, v)
		}
	}
	// Mask complete values before shorter overlapping values (including managed
	// flags such as "true") can expose the remainder of a longer secret.
	sort.Slice(w.secrets, func(i, j int) bool { return len(w.secrets[i]) > len(w.secrets[j]) })
	go func() {
		buffer := make([]byte, 2048)
		for {
			n, err := stderr.Read(buffer)
			if n > 0 {
				w.diagnosticMu.Lock()
				w.diagnostic += string(buffer[:n])
				if len(w.diagnostic) > 8192 {
					w.diagnostic = w.diagnostic[len(w.diagnostic)-8192:]
				}
				w.diagnosticMu.Unlock()
			}
			if err != nil {
				return
			}
		}
	}()
	started = true
	go func() {
		scan := bufio.NewScanner(out)
		// Native agents such as Pi echo user image Base64 blocks in message_start/message_end frames.
		scan.Buffer(make([]byte, 65536), 128<<20)
		var readErr error
		for scan.Scan() {
			var m map[string]any
			if err := json.Unmarshal(scan.Bytes(), &m); err != nil {
				readErr = errors.New("Harness wrote invalid JSON protocol output")
				break
			}
			_, hasID := m["id"]
			_, hasResult := m["result"]
			_, hasError := m["error"]
			if hasID && (hasResult || hasError) && stringValue(m, "method") == "" {
				key := fmt.Sprint(m["id"])
				w.mu.Lock()
				ch := w.pending[key]
				w.mu.Unlock()
				if ch != nil {
					r := wireResponse{result: objectValue(m, "result")}
					if hasError {
						b, _ := json.Marshal(m["error"])
						fields := objectValue(m, "error")
						r.err = classifiedNativeError(fields, stringValue(fields, "message"), fmt.Errorf("Harness RPC error: %.2000s", b))
					}
					select {
					case ch <- r:
					default:
					}
					continue
				}
			}
			if onMessage != nil {
				onMessage(m)
			}
		}
		if err := scan.Err(); err != nil {
			readErr = fmt.Errorf("Harness protocol read: %w", err)
		}
		if readErr != nil {
			_ = killOwnedProcess(cmd)
		}
		err := cmd.Wait()
		if relay != nil {
			relay.close()
		}
		err = errors.Join(err, releaseOwnedProcess(cmd))
		if readErr != nil {
			err = readErr
		}
		if err == nil {
			err = io.EOF
		}
		err = w.diagnosticError(err)
		w.mu.Lock()
		w.exitErr = err
		w.mu.Unlock()
		close(w.done)
		if onExit != nil {
			onExit(err)
		}
	}()
	return w, nil
}

func (w *Wire) Call(ctx context.Context, method string, params any) (map[string]any, error) {
	future, err := w.StartCall(ctx, method, params)
	if err != nil {
		return nil, err
	}
	response := <-future
	return response.result, response.err
}

// StartCall is a submission barrier: on success the complete JSON request is on
// the pipe before a later cancellation can be written. Responses stay asynchronous.
func (w *Wire) StartCall(ctx context.Context, method string, params any) (<-chan wireResponse, error) {
	id := w.next.Add(1)
	key := fmt.Sprint(id)
	ch := make(chan wireResponse, 1)
	w.mu.Lock()
	w.pending[key] = ch
	w.mu.Unlock()
	if err := w.sendContext(ctx, map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}); err != nil {
		w.mu.Lock()
		delete(w.pending, key)
		w.mu.Unlock()
		return nil, w.diagnosticError(err)
	}
	future := make(chan wireResponse, 1)
	go func() {
		defer func() { w.mu.Lock(); delete(w.pending, key); w.mu.Unlock() }()
		select {
		case r := <-ch:
			future <- r
		case <-ctx.Done():
			future <- wireResponse{err: w.diagnosticError(ctx.Err())}
		case <-w.done:
			w.mu.Lock()
			err := w.exitErr
			w.mu.Unlock()
			future <- wireResponse{err: fmt.Errorf("Harness protocol disconnected: %w", err)}
		}
	}()
	return future, nil
}

func (w *Wire) diagnosticError(err error) error {
	if err == nil {
		return nil
	}
	w.diagnosticMu.Lock()
	tail := w.diagnostic
	w.diagnosticMu.Unlock()
	for _, secret := range w.secrets {
		tail = strings.ReplaceAll(tail, secret, "[redacted]")
	}
	if tail == "" {
		return err
	}
	return fmt.Errorf("%w; stderr: %.4000s", err, tail)
}
func (w *Wire) Send(m map[string]any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return w.sendContext(ctx, m)
}
func (w *Wire) sendContext(ctx context.Context, m map[string]any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	// Images travel only to the owned native process, never through durable JSON state.
	if len(b) > (1<<20)+nativePromptImageBytes(m) {
		return errors.New("Harness protocol request exceeds 1 MiB")
	}
	result := make(chan error, 1)
	var writing atomic.Bool
	go func() {
		w.writeMu.Lock()
		defer w.writeMu.Unlock()
		if err := ctx.Err(); err != nil {
			result <- err
			return
		}
		if !writing.CompareAndSwap(false, true) {
			result <- ctx.Err()
			return
		}
		select {
		case <-w.done:
			result <- errors.New("Harness is no longer running")
			return
		default:
		}
		_, err := w.in.Write(append(b, '\n'))
		result <- err
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		// A cancelled request still waiting for the write lock never touched
		// the pipe. An in-progress write must be stopped to avoid partial JSON.
		if !writing.CompareAndSwap(false, true) {
			select {
			case <-result:
			default:
				_ = w.in.Close()
				_ = killOwnedProcess(w.cmd)
			}
		}
		return ctx.Err()
	case <-w.done:
		return errors.New("Harness process disconnected while sending")
	}
}
func (w *Wire) Reply(id any, result any, rpcErr any) error {
	m := map[string]any{"jsonrpc": "2.0", "id": id}
	if rpcErr != nil {
		m["error"] = rpcErr
	} else {
		m["result"] = result
	}
	return w.Send(m)
}
func (w *Wire) Done() <-chan struct{} { return w.done }
func (w *Wire) Close() error {
	var err error
	w.closeOnce.Do(func() {
		_ = w.in.Close()
		select {
		case <-w.done:
		case <-time.After(750 * time.Millisecond):
			err = killOwnedProcess(w.cmd)
			select {
			case <-w.done:
			case <-time.After(3 * time.Second):
				err = errors.Join(err, errors.New("owned Harness did not exit after termination"))
			}
		}
	})
	return err
}
