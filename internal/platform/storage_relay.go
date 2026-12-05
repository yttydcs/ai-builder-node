package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type NodeStorageReport struct {
	DataRoot     string   `json:"dataRoot"`
	WorkspaceDir string   `json:"workspaceDir"`
	StorageDir   string   `json:"storageDir"`
	CacheDir     string   `json:"cacheDir"`
	AllowedRoots []string `json:"allowedRoots"`
	TotalBytes   uint64   `json:"totalBytes"`
	FreeBytes    uint64   `json:"freeBytes"`
}

func (r *Runtime) storageReport() NodeStorageReport {
	report := NodeStorageReport{
		DataRoot: r.cfg.DataRoot, WorkspaceDir: r.cfg.WorkspaceDir,
		StorageDir: r.cfg.StorageDir, CacheDir: r.cfg.CacheDir,
	}
	if r.sandbox != nil {
		for _, root := range r.sandbox.roots {
			report.AllowedRoots = append(report.AllowedRoots, root.path)
		}
		total, free, err := storageDiskUsage(report.StorageDir)
		if err == nil {
			report.TotalBytes, report.FreeBytes = total, free
		} else if !errors.Is(err, errors.ErrUnsupported) {
			slog.Debug("storage disk usage unavailable", "error", err)
		}
	}
	return report
}

type storageHello struct {
	Type            string             `json:"type"`
	ProtocolVersion int                `json:"protocolVersion"`
	InstanceID      string             `json:"instanceId,omitempty"`
	Storage         *NodeStorageReport `json:"storage,omitempty"`
}

type storageRequest struct {
	Type       string `json:"type"`
	ID         string `json:"id"`
	Op         string `json:"op"`
	BasePath   string `json:"basePath,omitempty"`
	RelPath    string `json:"relPath,omitempty"`
	ToRelPath  string `json:"toRelPath,omitempty"`
	Recursive  bool   `json:"recursive,omitempty"`
	TransferID string `json:"transferId,omitempty"`
	Offset     int64  `json:"offset,omitempty"`
	Length     int64  `json:"length"`
	Overwrite  bool   `json:"overwrite,omitempty"`
}

type storageResponse struct {
	Type    string             `json:"type"`
	ID      string             `json:"id"`
	OK      bool               `json:"ok"`
	Code    string             `json:"code,omitempty"`
	Error   string             `json:"error,omitempty"`
	Entry   *StorageRawEntry   `json:"entry,omitempty"`
	Entries *[]StorageRawEntry `json:"entries,omitempty"`
	Disk    *NodeStorageReport `json:"disk,omitempty"`
}

type storageReceipt struct {
	OK          bool   `json:"ok"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256,omitempty"`
	MtimeUnixMS int64  `json:"mtimeUnixMs"`
	Error       string `json:"error,omitempty"`
}

func storageRelayURL(origin, machineID string, allowInsecure bool) (*url.URL, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || !safeID.MatchString(machineID) {
		return nil, errors.New("invalid storage relay origin or machine ID")
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		ip := net.ParseIP(u.Hostname())
		if !allowInsecure && !strings.EqualFold(u.Hostname(), "localhost") && (ip == nil || !ip.IsLoopback()) {
			return nil, errors.New("storage relay requires TLS or explicit allowInsecureHTTP")
		}
		u.Scheme = "ws"
	default:
		return nil, errors.New("invalid storage relay scheme")
	}
	u.Path = "/api/v1/machines/" + machineID + "/storage-relay"
	return u, nil
}

func (r *Runtime) storageRelayLoop(ctx context.Context) {
	id, token := r.store.Credentials()
	u, err := storageRelayURL(r.cfg.ControllerURL, id, r.cfg.AllowInsecureHTTP)
	if err != nil {
		slog.Warn("storage relay disabled", "error", err)
		return
	}
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	relay := storageRelay{
		runtime: r, client: client, authorization: "Bearer " + token,
		transfersURL: r.cfg.ControllerURL + "/api/v1/node/storage-transfers/",
	}
	delay := time.Second
	for ctx.Err() == nil {
		dial, cancel := context.WithTimeout(ctx, 15*time.Second)
		conn, resp, err := websocket.Dial(dial, u.String(), &websocket.DialOptions{
			HTTPHeader: http.Header{"Authorization": {relay.authorization}},
			HTTPClient: client,
		})
		cancel()
		if err == nil {
			delay = time.Second
			if err := relay.serve(ctx, conn); err != nil && ctx.Err() == nil {
				slog.Debug("storage relay disconnected")
			}
		} else if resp != nil {
			if resp.Body != nil {
				resp.Body.Close()
			}
			if resp.StatusCode == http.StatusNotFound {
				delay = 30 * time.Second
			}
		}
		if !wait(ctx, delay) {
			return
		}
		delay = min(30*time.Second, delay*2)
	}
}

type storageRelay struct {
	runtime       *Runtime
	client        *http.Client
	authorization string
	transfersURL  string
}

func (r storageRelay) serve(parent context.Context, conn *websocket.Conn) error {
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		conn.CloseNow()
		workers.Wait()
	}()
	conn.SetReadLimit(remoteMessageLimit) // Only JSON requests travel over this connection.
	write := func(message any) error {
		wc, done := context.WithTimeout(ctx, 10*time.Second)
		defer done()
		return wsjson.Write(wc, conn, message)
	}
	report := r.runtime.storageReport()
	if err := write(storageHello{Type: "hello", ProtocolVersion: 1, InstanceID: r.runtime.instance, Storage: &report}); err != nil {
		return err
	}
	hc, done := context.WithTimeout(ctx, 15*time.Second)
	kind, raw, err := conn.Read(hc)
	done()
	if err != nil {
		return err
	}
	var ack storageHello
	if kind != websocket.MessageText || json.Unmarshal(raw, &ack) != nil || ack.Type != "hello_ack" || ack.ProtocolVersion != 1 {
		return errors.New("invalid storage relay acknowledgement")
	}
	workers.Go(func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pc, done := context.WithTimeout(ctx, 10*time.Second)
				err := conn.Ping(pc)
				done()
				if err != nil {
					cancel()
					return
				}
			}
		}
	})
	for {
		kind, raw, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var req storageRequest
		if kind != websocket.MessageText || json.Unmarshal(raw, &req) != nil || req.Type != "req" || req.ID == "" {
			return errors.New("invalid storage relay request")
		}
		workers.Go(func() {
			if err := r.handle(ctx, parent, req, func(res storageResponse) error { return write(res) }); err != nil {
				cancel()
			}
		})
	}
}

func storageErrorCode(err error) string {
	switch {
	case errors.Is(err, errStoragePathForbidden):
		return "STORAGE_PATH_FORBIDDEN"
	case errors.Is(err, os.ErrNotExist):
		return "NOT_FOUND"
	case errors.Is(err, os.ErrExist):
		return "CONFLICT"
	}
	// os.Root's escape error has no exported sentinel.
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if cause.Error() == "path escapes from parent" {
			return "STORAGE_PATH_FORBIDDEN"
		}
	}
	return "STORAGE_FAILED"
}

func (r storageRelay) errorText(err error) string {
	token := strings.TrimPrefix(r.authorization, "Bearer ")
	if token == "" {
		return err.Error()
	}
	return strings.ReplaceAll(err.Error(), token, "[redacted]")
}

func (r storageRelay) handle(ctx, parent context.Context, req storageRequest, reply func(storageResponse) error) error {
	res := storageResponse{Type: "res", ID: req.ID, OK: true}
	fail := func(err error) error {
		res.OK, res.Code, res.Error = false, storageErrorCode(err), r.errorText(err)
		return reply(res)
	}
	sandbox, base, name := r.runtime.sandbox, req.BasePath, req.RelPath
	var err error
	switch req.Op {
	case "ping":
		report := r.runtime.storageReport()
		res.Disk = &report
	case "disk_usage":
		resolved, resolveErr := sandbox.ResolveBaseRoot(base)
		if resolveErr != nil {
			err = resolveErr
			break
		}
		report := r.runtime.storageReport()
		if total, free, usageErr := storageDiskUsage(resolved); usageErr == nil {
			report.TotalBytes, report.FreeBytes = total, free
		}
		res.Disk = &report
	case "stat":
		var entry StorageRawEntry
		entry, err = sandbox.Stat(base, name)
		if err == nil {
			res.Entry = &entry
		}
	case "readdir":
		var entries []StorageRawEntry
		entries, err = sandbox.ReadDir(base, name)
		if err == nil {
			res.Entries = &entries
		}
	case "mkdir":
		err = sandbox.MkdirAll(base, name)
	case "delete":
		err = sandbox.Delete(base, name, req.Recursive)
	case "rename":
		err = sandbox.Rename(base, name, req.ToRelPath)
	case "open_read", "open_write":
		if !safeID.MatchString(req.TransferID) {
			return fail(errors.New("storage transfer requires a valid transfer ID"))
		}
		endpoint := r.transfersURL + req.TransferID
		if req.Op == "open_read" {
			read, err := sandbox.OpenReadRange(base, name, req.Offset, req.Length)
			if err != nil {
				return fail(err)
			}
			defer read.Close()
			res.Entry = &read.entry
			if err := reply(res); err != nil {
				return err
			}
			if err := r.postRead(ctx, endpoint, read); err != nil && ctx.Err() == nil {
				slog.Warn("storage read transfer failed", "error", err)
			}
			return nil
		}
		upload, err := sandbox.prepareWrite(base, name, req.Overwrite)
		if err != nil {
			return fail(err)
		}
		if err := reply(res); err != nil {
			if upload.Close() != nil {
				slog.Warn("storage upload cleanup failed")
			}
			return err
		}
		receipt, err := r.getWrite(ctx, endpoint, upload)
		if cleanupErr := upload.Close(); cleanupErr != nil {
			slog.Warn("storage upload cleanup failed")
		}
		if err != nil {
			receipt = storageReceipt{Error: r.errorText(err)}
		}
		if err := r.complete(parent, endpoint, receipt); err != nil && parent.Err() == nil {
			slog.Warn("storage upload receipt failed", "error", err)
		}
		return nil
	default:
		err = errors.New("unsupported storage operation")
	}
	if err != nil {
		return fail(err)
	}
	return reply(res)
}

func (r storageRelay) transfer(req *http.Request) (*http.Response, error) {
	req.Header.Set("Authorization", r.authorization)
	resp, err := r.client.Do(req)
	if err != nil {
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		return nil, errors.New("storage transfer HTTP request failed")
	}
	return resp, nil
}

func (r storageRelay) postRead(ctx context.Context, endpoint string, read *storageRead) error {
	var body io.Reader = read
	if read.Size() == 0 {
		body = http.NoBody
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return err
	}
	req.ContentLength = read.Size()
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Storage-Total-Size", strconv.FormatInt(read.entry.Size, 10))
	req.Header.Set("X-Storage-Mtime-Ms", strconv.FormatInt(read.entry.MtimeUnixMS, 10))
	resp, err := r.transfer(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("storage read returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (r storageRelay) getWrite(ctx context.Context, endpoint string, upload *storageWrite) (storageReceipt, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return storageReceipt{}, err
	}
	resp, err := r.transfer(req)
	if err != nil {
		return storageReceipt{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return storageReceipt{}, fmt.Errorf("storage upload returned HTTP %d", resp.StatusCode)
	}
	return upload.WriteStreamAtomic(ctx, resp.Body)
}

func (r storageRelay) complete(ctx context.Context, endpoint string, receipt storageReceipt) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var payload any = receipt
	if !receipt.OK {
		payload = struct {
			OK    bool   `json:"ok"`
			Error string `json:"error"`
		}{Error: receipt.Error}
	}
	var body bytes.Buffer
	if err := json.NewEncoder(&body).Encode(payload); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/complete", &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.transfer(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("storage upload receipt returned HTTP %d", resp.StatusCode)
	}
	return nil
}
