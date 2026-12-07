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
	"path/filepath"
	"strings"
	"time"
)

type Client struct {
	base  string
	store *Store
	http  *http.Client
}
type ControllerError struct {
	Status  int
	Code    string
	Message string
}

// Download outside the JSON transport: attachment bytes never enter durable commands/outbox.
// A temporary file and rename ensure retries cannot reuse a partially written download.
func (c *Client) DownloadCommandAttachment(ctx context.Context, commandID, assetID, destPath string, maxBytes int64) error {
	if !safeID.MatchString(commandID) || !safeID.MatchString(assetID) || maxBytes < 0 || maxBytes > 64<<20 {
		return errors.New("invalid attachment download metadata")
	}
	_, token := c.store.Credentials()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/node/commands/"+commandID+"/attachments/"+assetID, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("download attachment: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return &ControllerError{Status: resp.StatusCode, Code: "ATTACHMENT_DOWNLOAD_FAILED", Message: "controller rejected the attachment download"}
	}
	if resp.ContentLength >= 0 && resp.ContentLength != maxBytes {
		return errors.New("attachment content length does not match metadata")
	}
	f, err := os.CreateTemp(filepath.Dir(destPath), ".attachment-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := protectPrivateFile(f.Name()); err != nil {
		return errors.Join(err, f.Close())
	}
	written, copyErr := io.Copy(f, io.LimitReader(resp.Body, maxBytes+1))
	closeErr := f.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		return err
	}
	if written != maxBytes {
		return errors.New("attachment download size does not match metadata")
	}
	return os.Rename(f.Name(), destPath)
}

func (e *ControllerError) Error() string {
	return fmt.Sprintf("controller HTTP %d %s: %.1000s", e.Status, e.Code, e.Message)
}
func permanentControllerError(err error) bool {
	var apiErr *ControllerError
	return errors.As(err, &apiErr) && ((apiErr.Status >= 400 && apiErr.Status < 500 && apiErr.Status != 408 && apiErr.Status != 429) || (apiErr.Status == 507 && apiErr.Code == "STATE_CAPACITY") || apiErr.Code == "INVALID_ACK" || apiErr.Code == "INVALID_RESPONSE")
}

func NewClient(base string, s *Store) *Client {
	return &Client{base: base + "/api/v1", store: s, http: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("controller redirects are refused") }}}
}
func (c *Client) request(ctx context.Context, method, path, token string, body any, out any) error {
	var data []byte
	var err error
	if body != nil {
		if raw, ok := body.(json.RawMessage); ok {
			data = raw
		} else {
			data, err = json.Marshal(body)
			if err != nil {
				return err
			}
		}
	}
	if len(data) > 1<<20 {
		return errors.New("controller request exceeds 1 MiB")
	}
	r, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.http.Do(r)
	if err != nil {
		return errors.New("controller connection failed; local Harnesses remain owned and running")
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		return err
	}
	if len(raw) > 1<<20 {
		return errors.New("controller response exceeds 1 MiB")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var envelope struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(raw, &envelope)
		msg := strings.ReplaceAll(envelope.Error.Message, token, "[redacted]")
		return &ControllerError{Status: resp.StatusCode, Code: envelope.Error.Code, Message: msg}
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return &ControllerError{Status: resp.StatusCode, Code: "INVALID_RESPONSE", Message: "controller returned invalid JSON"}
		}
	} else {
		var ack struct {
			OK bool `json:"ok"`
		}
		if err := json.Unmarshal(raw, &ack); err != nil || !ack.OK {
			return &ControllerError{Status: resp.StatusCode, Code: "INVALID_ACK", Message: "controller did not acknowledge the operation with ok:true"}
		}
	}
	return nil
}

func (c *Client) Enroll(ctx context.Context, payload any, token string) error {
	var result struct {
		MachineID string `json:"machineId"`
		NodeToken string `json:"nodeToken"`
	}
	if token == "" {
		return errors.New("first enrollment requires AI_BUILDER_ENROLLMENT_TOKEN")
	}
	if err := c.request(ctx, http.MethodPost, "/machines/enroll", token, payload, &result); err != nil {
		return err
	}
	if !safeID.MatchString(result.MachineID) || result.NodeToken == "" {
		return errors.New("controller returned invalid enrollment credentials")
	}
	return c.store.Enroll(result.MachineID, result.NodeToken)
}
func (c *Client) Heartbeat(ctx context.Context, payload any) error {
	id, token := c.store.Credentials()
	return c.request(ctx, http.MethodPost, "/machines/"+id+"/heartbeat", token, payload, nil)
}
func (c *Client) Commands(ctx context.Context) ([]Command, error) {
	id, token := c.store.Credentials()
	var result struct {
		Commands []Command `json:"commands"`
	}
	err := c.request(ctx, http.MethodGet, "/machines/"+id+"/commands", token, nil, &result)
	return result.Commands, err
}
func (c *Client) FlushOne(ctx context.Context) (bool, error) {
	delivery, ok := c.store.nextDelivery()
	if !ok {
		return false, nil
	}
	id, token := c.store.Credentials()
	if len(delivery.prefix) == 1 && (delivery.path == "/machines/"+id+"/account-quota" || legacyCatalogOnly(delivery.prefix[0])) {
		return true, c.store.acknowledgeDelivery(delivery)
	}
	body := normalizeLegacyColdCatalogAck(delivery.path, delivery.body)
	if err := c.request(ctx, http.MethodPost, delivery.path, token, body, nil); err != nil {
		if len(delivery.prefix) == 1 || !atomicEventBatchRejection(err) {
			return false, err
		}
		// These Controller validation errors reject the entire transaction. Send
		// only the original head once so a bad later entry cannot pin valid work.
		// Uncertain transport/server outcomes never take this fallback.
		head := delivery.prefix[0]
		delivery = outboxDelivery{path: head.Path, body: head.Body, prefix: delivery.prefix[:1]}
		if err := c.request(ctx, http.MethodPost, head.Path, token, head.Body, nil); err != nil {
			return false, err
		}
	}
	return true, c.store.acknowledgeDelivery(delivery)
}

func atomicEventBatchRejection(err error) bool {
	var response *ControllerError
	if !errors.As(err, &response) {
		return false
	}
	return response.Status == 400 && response.Code == "INVALID_ARGUMENT" || response.Status == 409 && (response.Code == "EVENT_CONFLICT" || response.Code == "STATE_CONFLICT")
}

// Do not surface Controller error messages from credential routes: an upstream
// error may echo a submitted key. Only bounded status information is public.
func accountPayloadAPIError(err error) error {
	if err == nil {
		return nil
	}
	var response *ControllerError
	if errors.As(err, &response) {
		return &ControllerError{Status: response.Status, Code: "ACCOUNT_SYNC_FAILED", Message: "controller rejected the account payload transfer"}
	}
	return errors.New("account payload transfer failed")
}

func (c *Client) FetchAccountSyncPayload(ctx context.Context, opID string) (AccountPayloadEnvelope, string, int, error) {
	var response struct {
		Payload        json.RawMessage `json:"payload"`
		AccountID      string          `json:"accountId"`
		AccountVersion int             `json:"accountVersion"`
	}
	if !safeID.MatchString(opID) {
		return AccountPayloadEnvelope{}, "", 0, errors.New("invalid account sync operation identity")
	}
	id, token := c.store.Credentials()
	err := c.request(ctx, http.MethodGet, "/machines/"+id+"/account-sync/"+opID+"/payload", token, nil, &response)
	if err != nil {
		return AccountPayloadEnvelope{}, "", 0, accountPayloadAPIError(err)
	}
	if !safeID.MatchString(response.AccountID) || response.AccountVersion < 1 {
		return AccountPayloadEnvelope{}, "", 0, errors.New("invalid account payload response metadata")
	}
	var payload AccountPayloadEnvelope
	if len(response.Payload) > accountPayloadMaxBytes || json.Unmarshal(response.Payload, &payload) != nil {
		return AccountPayloadEnvelope{}, "", 0, errors.New("account payload must be valid JSON of at most 128 KiB")
	}
	if err := validateAccountPayload(payload, payload.Vendor); err != nil {
		return AccountPayloadEnvelope{}, "", 0, err
	}
	return payload, response.AccountID, response.AccountVersion, nil
}

func (c *Client) UploadAccountSyncPayload(ctx context.Context, opID string, payload AccountPayloadEnvelope, state MachineAccountState) (string, int, string, error) {
	if !safeID.MatchString(opID) {
		return "", 0, "", errors.New("invalid account sync operation identity")
	}
	if err := validateAccountPayload(payload, payload.Vendor); err != nil {
		return "", 0, "", err
	}
	body := struct {
		Payload AccountPayloadEnvelope `json:"payload"`
		State   MachineAccountState    `json:"state"`
	}{payload, state}
	raw, err := json.Marshal(body)
	if err != nil || len(raw) > 256<<10 {
		return "", 0, "", errors.New("account payload upload exceeds the 256 KiB limit")
	}
	var response struct {
		OK             bool   `json:"ok"`
		AccountID      string `json:"accountId"`
		AccountVersion int    `json:"accountVersion"`
		PayloadHash    string `json:"payloadHash"`
	}
	id, token := c.store.Credentials()
	if err := c.request(ctx, http.MethodPost, "/machines/"+id+"/account-sync/"+opID+"/payload", token, json.RawMessage(raw), &response); err != nil {
		return "", 0, "", accountPayloadAPIError(err)
	}
	hash, _ := payload.PayloadHash()
	if !response.OK || !safeID.MatchString(response.AccountID) || response.AccountVersion < 1 || response.PayloadHash != hash {
		return "", 0, "", errors.New("invalid account payload upload acknowledgement")
	}
	return response.AccountID, response.AccountVersion, response.PayloadHash, nil
}
