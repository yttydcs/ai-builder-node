package platform

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type Outgoing struct {
	Path string          `json:"path"`
	Body json.RawMessage `json:"body"`
}
type CommandRecord struct {
	Fingerprint  string         `json:"fingerprint"`
	Complete     bool           `json:"complete"`
	Result       map[string]any `json:"result,omitempty"`
	InspectionAt int64          `json:"inspectionAt,omitempty"`
}
type SavedCapabilities struct {
	Fingerprint  string       `json:"fingerprint"`
	Capabilities Capabilities `json:"capabilities"`
}

type NativeBinding struct {
	NativeID           string `json:"nativeId"`
	Cwd                string `json:"cwd"`
	ProfileFingerprint string `json:"profileFingerprint"`
	ProjectID          string `json:"projectId,omitempty"`
}
type diskState struct {
	BuiltinSkillHashes map[string]string            `json:"builtinSkillHashes,omitempty"`
	MachineSettings    *MachineSettingsResult       `json:"machineSettings,omitempty"`
	Version            int                          `json:"version"`
	ControllerURL      string                       `json:"controllerUrl"`
	MachineID          string                       `json:"machineId"`
	NodeToken          string                       `json:"nodeToken"`
	Commands           map[string]CommandRecord     `json:"commands"`
	Outbox             []Outgoing                   `json:"outbox"`
	ActiveSessions     map[string]bool              `json:"activeSessionIds"`
	Profiles           map[string]SavedCapabilities `json:"negotiatedProfiles"`
	NativeBindings     map[string]NativeBinding     `json:"nativeBindings"`
}
type Store struct {
	mu    sync.Mutex
	path  string
	data  diskState
	lease io.Closer
}

func randomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("system random source unavailable")
	}
	return hex.EncodeToString(b[:])
}

func OpenStore(path, controller string) (*Store, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("AI_BUILDER_NODE_STATE must be an absolute private state path")
	}
	s := &Store{path: path, data: diskState{Version: 2, ControllerURL: controller, Commands: map[string]CommandRecord{}, Outbox: []Outgoing{}, ActiveSessions: map[string]bool{}, Profiles: map[string]SavedCapabilities{}, NativeBindings: map[string]NativeBinding{}}}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	lease, err := lockState(path + ".lock")
	if err != nil {
		return nil, fmt.Errorf("node state is already owned or cannot be locked: %w", err)
	}
	s.lease = lease
	success := false
	defer func() {
		if !success {
			_ = lease.Close()
		}
	}()
	info, err := os.Lstat(path)
	if err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("node state must be a regular file, not a symlink")
		}
		if err := checkPrivateFile(path, info); err != nil {
			return nil, err
		}
		if info.Size() > 128<<20 {
			return nil, errors.New("node state exceeds 128 MiB")
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if len(raw) > 128<<20 {
			return nil, errors.New("node state exceeds 128 MiB")
		}
		var loaded diskState
		var required map[string]json.RawMessage
		if json.Unmarshal(raw, &required) != nil {
			return nil, errors.New("node state is not a valid JSON object")
		}
		for _, key := range []string{"version", "controllerUrl", "machineId", "nodeToken", "commands", "outbox", "activeSessionIds", "negotiatedProfiles"} {
			value, ok := required[key]
			if !ok || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				return nil, errors.New("node state is missing required versioned metadata")
			}
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		if err := decoder.Decode(&loaded); err != nil {
			return nil, errors.New("node state is corrupt; preserve it and restore a verified backup")
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return nil, errors.New("node state must contain one JSON object")
		}
		if (loaded.Version != 1 && loaded.Version != 2) || loaded.ControllerURL != controller || loaded.Commands == nil || loaded.Outbox == nil {
			return nil, errors.New("node state has an incompatible version or belongs to another controller")
		}
		if settings := loaded.MachineSettings; settings != nil && (loaded.Version != 2 || settings.Capacity < 1 || settings.Capacity > 256 || settings.SettingsVersion < 1 || settings.SettingsVersion > maximumSettingsVersion) {
			return nil, errors.New("node state has invalid machine settings")
		}
		if loaded.ActiveSessions == nil || loaded.Profiles == nil {
			return nil, errors.New("node state has invalid recovery metadata")
		}
		if loaded.Version == 2 && loaded.NativeBindings == nil || loaded.Version == 1 && loaded.NativeBindings != nil {
			return nil, errors.New("node state has invalid versioned native binding metadata")
		}
		if loaded.Version == 1 {
			if _, exists := required["nativeBindings"]; exists {
				return nil, errors.New("v1 node state contains v2 native ownership fields")
			}
		}
		if len(loaded.NativeBindings) > 20000 {
			return nil, errors.New("node native binding capacity exceeded")
		}
		for key, binding := range loaded.NativeBindings {
			if !validNativeBinding(binding) || key != nativeBindingKey(binding.ProfileFingerprint, binding.NativeID) {
				return nil, errors.New("node state contains invalid native ownership metadata")
			}
		}
		if (loaded.MachineID == "") != (loaded.NodeToken == "") {
			return nil, errors.New("node state contains partial enrollment credentials")
		}
		if loaded.MachineID != "" && !safeID.MatchString(loaded.MachineID) {
			return nil, errors.New("node state has an invalid machine identity")
		}
		if loaded.MachineID == "" && (len(loaded.Commands) > 0 || len(loaded.Outbox) > 0 || len(loaded.ActiveSessions) > 0) {
			return nil, errors.New("unenrolled node state contains owned commands or events")
		}
		if len(loaded.Outbox) > recoveryOutboxLimit {
			return nil, errors.New("node state outbox exceeds supported capacity")
		}
		for id, record := range loaded.Commands {
			if !safeID.MatchString(id) || !validFingerprint(record.Fingerprint) {
				return nil, errors.New("node state has invalid command metadata")
			}
			if record.InspectionAt < 0 || loaded.Version == 1 && record.InspectionAt != 0 {
				return nil, errors.New("node state has invalid versioned inspection metadata")
			}
			if record.Complete {
				ok, isBool := record.Result["ok"].(bool)
				if !isBool || (!ok && stringValue(record.Result, "error") == "") {
					return nil, errors.New("node state has invalid completed command outcome")
				}
			}
		}
		for id, active := range loaded.ActiveSessions {
			if !safeID.MatchString(id) || !active {
				return nil, errors.New("node state has invalid active session metadata")
			}
		}
		for id, profile := range loaded.Profiles {
			if !safeID.MatchString(id) || !validFingerprint(profile.Fingerprint) || !profile.Capabilities.Prompt {
				return nil, errors.New("node state has invalid negotiated profile metadata")
			}
		}
		for _, item := range loaded.Outbox {
			if !strings.HasPrefix(item.Path, "/machines/"+loaded.MachineID+"/") || strings.ContainsAny(item.Path, "?#\\") || strings.Contains(item.Path, "..") || len(item.Body) == 0 || len(item.Body) > 1<<20 || !json.Valid(item.Body) {
				return nil, errors.New("node state contains invalid or foreign outbox data")
			}
		}
		if loaded.Version == 1 {
			if err := backupNodeV1(path, raw); err != nil {
				return nil, fmt.Errorf("preserve node v1 before migration: %w", err)
			}
			loaded.Version = 2
			loaded.NativeBindings = map[string]NativeBinding{}
		}
		s.data = loaded
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for id, record := range s.data.Commands {
		if !record.Complete {
			record.Complete = true
			record.Result = map[string]any{"ok": false, "error": "Node restarted during command; outcome is unknown. Native history may be resumed in a new session when supported."}
			s.data.Commands[id] = record
			if err := s.appendWithLimitLocked(recoveryOutboxLimit, "/machines/"+s.data.MachineID+"/commands/"+id+"/result", record.Result); err != nil {
				return nil, err
			}
		}
	}
	for id := range s.data.ActiveSessions {
		if !safeID.MatchString(id) {
			return nil, errors.New("node state has an invalid owned session identity")
		}
		event := Event{EventID: randomID(), Type: "status", Data: map[string]any{"status": "interrupted"}}
		if err := s.appendWithLimitLocked(recoveryOutboxLimit, "/machines/"+s.data.MachineID+"/sessions/"+id+"/events", map[string]any{"events": []Event{event}}); err != nil {
			return nil, err
		}
	}
	s.data.ActiveSessions = map[string]bool{}
	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	success = true
	return s, nil
}
func validFingerprint(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func nativeBindingKey(fingerprint, nativeID string) string {
	digest := sha256.Sum256([]byte(fingerprint + "\x00" + nativeID))
	return hex.EncodeToString(digest[:])
}

func (s *Store) NativeBinding(fingerprint, nativeID string) (NativeBinding, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.data.NativeBindings[nativeBindingKey(fingerprint, nativeID)]
	return value, ok
}

func (s *Store) SaveNativeBinding(fingerprint, nativeID, cwd, projectID string) error {
	binding := NativeBinding{NativeID: nativeID, Cwd: cwd, ProfileFingerprint: fingerprint, ProjectID: projectID}
	if !validNativeBinding(binding) {
		return errors.New("Harness returned invalid native ownership metadata")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := nativeBindingKey(fingerprint, nativeID)
	if old, ok := s.data.NativeBindings[key]; ok && old.ProjectID != "" && old.ProjectID != projectID {
		return errors.New("native session is already bound to another project")
	}
	if _, exists := s.data.NativeBindings[key]; !exists && len(s.data.NativeBindings) >= 20000 {
		return errors.New("native session ownership capacity exceeded")
	}
	s.data.NativeBindings[key] = binding
	return s.saveLocked()
}

func validNativeBinding(binding NativeBinding) bool {
	return validFingerprint(binding.ProfileFingerprint) && binding.NativeID != "" && len(binding.NativeID) <= 4096 && utf8.ValidString(binding.NativeID) && !strings.ContainsRune(binding.NativeID, 0) && filepath.IsAbs(binding.Cwd) && len(binding.Cwd) <= 32768 && utf8.ValidString(binding.Cwd) && !strings.ContainsRune(binding.Cwd, 0) && (binding.ProjectID == "" || safeID.MatchString(binding.ProjectID))
}

func backupNodeV1(path string, raw []byte) error {
	digest := sha256.Sum256(raw)
	backup := path + ".v1." + hex.EncodeToString(digest[:]) + ".bak"
	file, err := os.OpenFile(backup, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		info, err := os.Lstat(backup)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("v1 backup path is not a private regular file")
		}
		if err := checkPrivateFile(backup, info); err != nil {
			return err
		}
		previous, err := os.ReadFile(backup)
		if err != nil || !bytes.Equal(previous, raw) {
			return errors.New("existing v1 backup does not match the source state")
		}
		return nil
	}
	if err != nil {
		return err
	}
	if err = protectPrivateFile(backup); err == nil {
		_, err = file.Write(raw)
	}
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}
func (s *Store) SetActive(id string, active bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if active {
		s.data.ActiveSessions[id] = true
	} else {
		delete(s.data.ActiveSessions, id)
	}
	return s.saveLocked()
}
func (s *Store) SaveCapabilities(id, hash string, caps Capabilities) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.Profiles[id] = SavedCapabilities{hash, caps}
	return s.saveLocked()
}
func (s *Store) KnownCapabilities(id, hash string) (Capabilities, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	saved, ok := s.data.Profiles[id]
	return saved.Capabilities, ok && saved.Fingerprint == hash
}
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lease != nil {
		err := s.lease.Close()
		s.lease = nil
		return err
	}
	return nil
}
func (s *Store) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0700); err != nil {
		return err
	}
	raw, err := json.Marshal(s.data)
	if err != nil {
		return err
	}
	if len(raw) > 128<<20 {
		return errors.New("durable state exceeds 128 MiB; free controller connectivity before accepting more events")
	}
	f, err := os.CreateTemp(filepath.Dir(s.path), ".node-state-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	err = f.Chmod(0600)
	if err == nil {
		err = protectPrivateFile(name)
	}
	if err == nil {
		_, err = f.Write(raw)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, s.path); err != nil {
		return fmt.Errorf("atomic node state replacement: %w", err)
	}
	return nil
}
func (s *Store) Credentials() (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.MachineID, s.data.NodeToken
}
func (s *Store) Enroll(id, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.MachineID = id
	s.data.NodeToken = token
	return s.saveLocked()
}

const (
	outboxLimit = 10000
	// Startup may also settle pending commands and interrupted sessions.
	recoveryOutboxLimit = 2 * outboxLimit
)

func (s *Store) outboxFull() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data.Outbox) >= outboxLimit
}

func (s *Store) appendLocked(path string, body any) error {
	return s.appendWithLimitLocked(outboxLimit, path, body)
}

func (s *Store) appendWithLimitLocked(limit int, path string, body any) error {
	if len(s.data.Outbox) >= limit {
		return errors.New("durable outbox is full; restore controller connectivity")
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	if len(raw) > 1<<20 {
		return errors.New("outgoing event/result exceeds controller 1 MiB limit")
	}
	s.data.Outbox = append(s.data.Outbox, Outgoing{path, raw})
	return nil
}
func (s *Store) Queue(path string, body any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.appendLocked(path, body); err != nil {
		return err
	}
	return s.saveLocked()
}
func (s *Store) First() (Outgoing, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.data.Outbox) == 0 {
		return Outgoing{}, false
	}
	return s.data.Outbox[0], true
}

type outboxDelivery struct {
	path   string
	body   json.RawMessage
	prefix []Outgoing
}

// Only the existing contiguous durable head is batched. Control results and
// another session remain FIFO barriers; no event waits in memory to fill a batch.
func (s *Store) nextDelivery() (outboxDelivery, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.data.Outbox) == 0 {
		return outboxDelivery{}, false
	}
	copyItem := func(item Outgoing) Outgoing {
		return Outgoing{item.Path, append(json.RawMessage(nil), item.Body...)}
	}
	head := s.data.Outbox[0]
	delivery := outboxDelivery{path: head.Path, body: append(json.RawMessage(nil), head.Body...), prefix: []Outgoing{copyItem(head)}}
	parts, ok := deliveryEvents(head, s.data.MachineID)
	if !ok || len(head.Body) > 1<<20 || legacyCatalogOnly(head) {
		return delivery, true
	}
	const prefix = `{"events":[`
	const suffix = `]}`
	size := len(prefix) + len(suffix) + len(parts) - 1
	for _, part := range parts {
		size += len(part)
	}
	for _, item := range s.data.Outbox[1:] {
		if item.Path != head.Path || legacyCatalogOnly(item) {
			break
		}
		more, valid := deliveryEvents(item, s.data.MachineID)
		if !valid || len(parts)+len(more) > 128 {
			break
		}
		added := len(more)
		for _, part := range more {
			added += len(part)
		}
		if size+added > 1<<20 {
			break
		}
		size += added
		parts = append(parts, more...)
		delivery.prefix = append(delivery.prefix, copyItem(item))
	}
	if len(delivery.prefix) > 1 {
		body := bytes.NewBuffer(make([]byte, 0, size))
		body.WriteString(prefix)
		for i, part := range parts {
			if i > 0 {
				body.WriteByte(',')
			}
			body.Write(part)
		}
		body.WriteString(suffix)
		delivery.body = body.Bytes()
	}
	return delivery, true
}

func deliveryEvents(item Outgoing, machineID string) ([]json.RawMessage, bool) {
	path := strings.Split(item.Path, "/")
	if len(path) != 6 || path[1] != "machines" || path[2] != machineID || path[3] != "sessions" || !safeID.MatchString(path[4]) || path[5] != "events" {
		return nil, false
	}
	// Reject unknown or repeated envelope keys from batching, but retain the
	// original single-item request. Raw native data must not round-trip via float64.
	d := json.NewDecoder(bytes.NewReader(item.Body))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return nil, false
	}
	if token, err := d.Token(); err != nil || token != "events" {
		return nil, false
	}
	var events []json.RawMessage
	if err := d.Decode(&events); err != nil || len(events) == 0 || len(events) > 128 || d.More() {
		return nil, false
	}
	if token, err := d.Token(); err != nil || token != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return nil, false
	}
	for _, event := range events {
		if raw := bytes.TrimSpace(event); len(raw) == 0 || raw[0] != '{' {
			return nil, false
		}
	}
	return events, true
}

func (s *Store) commandResultDelivered(command Command) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.data.Commands[command.ID].Complete {
		return false
	}
	path := "/machines/" + command.MachineID + "/commands/" + command.ID + "/result"
	for _, item := range s.data.Outbox {
		if item.Path == path {
			return false
		}
	}
	return true
}

func (s *Store) hasPendingDelivery(path string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, item := range s.data.Outbox {
		if item.Path == path {
			return true
		}
	}
	return false
}

func (s *Store) acknowledgeDelivery(delivery outboxDelivery) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(delivery.prefix) == 0 || len(s.data.Outbox) < len(delivery.prefix) {
		return errors.New("durable outbox prefix changed before acknowledgement; entries retained")
	}
	for i, expected := range delivery.prefix {
		actual := s.data.Outbox[i]
		if actual.Path != expected.Path || !bytes.Equal(actual.Body, expected.Body) {
			return errors.New("durable outbox prefix changed before acknowledgement; entries retained")
		}
	}
	previous := s.data.Outbox
	previousCommands := s.data.Commands
	s.data.Outbox = append([]Outgoing{}, previous[len(delivery.prefix):]...)
	parts := strings.Split(delivery.path, "/")
	if len(delivery.prefix) == 1 && len(parts) == 6 && parts[3] == "commands" && parts[5] == "result" && s.data.Commands[parts[4]].InspectionAt > 0 {
		s.data.Commands = make(map[string]CommandRecord, len(previousCommands))
		for id, record := range previousCommands {
			s.data.Commands[id] = record
		}
		s.pruneInspectionsLocked()
	}
	if err := s.saveLocked(); err != nil {
		s.data.Outbox = previous
		s.data.Commands = previousCommands
		return err
	}
	return nil
}

func (s *Store) Acknowledge() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.data.Outbox) == 0 {
		return errors.New("outbox acknowledgement without pending item")
	}
	acknowledged := s.data.Outbox[0].Path
	s.data.Outbox = s.data.Outbox[1:]
	parts := strings.Split(acknowledged, "/")
	if len(parts) == 6 && parts[3] == "commands" && parts[5] == "result" && s.data.Commands[parts[4]].InspectionAt > 0 {
		s.pruneInspectionsLocked()
	}
	return s.saveLocked()
}

// Read-only inspections may be repeated after cache expiry. Mutating command
// deduplication and results still awaiting delivery must never be evicted.
func (s *Store) pruneInspectionsLocked() {
	pending := make(map[string]bool, len(s.data.Outbox))
	for _, item := range s.data.Outbox {
		pending[item.Path] = true
	}
	type candidate struct {
		id string
		at int64
	}
	completed := []candidate{}
	for id, record := range s.data.Commands {
		path := "/machines/" + s.data.MachineID + "/commands/" + id + "/result"
		if record.InspectionAt > 0 && record.Complete && !pending[path] {
			completed = append(completed, candidate{id, record.InspectionAt})
		}
	}
	if len(completed) <= 256 {
		return
	}
	sort.Slice(completed, func(i, j int) bool {
		if completed[i].at == completed[j].at {
			return completed[i].id < completed[j].id
		}
		return completed[i].at < completed[j].at
	})
	for _, value := range completed[:len(completed)-256] {
		delete(s.data.Commands, value.id)
	}
}
func (s *Store) Begin(c Command, fingerprint string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.data.Commands[c.ID]; ok {
		if old.Fingerprint != fingerprint {
			return false, errors.New("redelivered command ID has a different body")
		}
		if old.Complete {
			path := "/machines/" + c.MachineID + "/commands/" + c.ID + "/result"
			for _, item := range s.data.Outbox {
				if item.Path == path {
					return false, nil
				}
			}
			if err := s.appendLocked(path, old.Result); err != nil {
				return false, err
			}
			return false, s.saveLocked()
		}
		return false, nil
	}
	record := CommandRecord{Fingerprint: fingerprint}
	if c.Type == "script_start" || c.Type == "script_cancel" || c.Type == "workspace_files" || c.Type == "workspace_diff" || c.Type == "workspace_probe" || c.Type == "git_diff" || c.Type == "inspect" || c.Type == "inspect_cancel" || c.Type == "harness_sync" && (stringValue(c.Payload, "action") == "targets" || stringValue(c.Payload, "action") == "preview") {
		record.InspectionAt = time.Now().UnixNano()
	}
	s.data.Commands[c.ID] = record
	return true, s.saveLocked()
}
func (s *Store) Complete(c Command, result map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.data.Commands[c.ID]
	if !ok {
		return errors.New("unregistered command completion")
	}
	record.Complete = true
	record.Result = result
	s.data.Commands[c.ID] = record
	if err := s.appendLocked("/machines/"+c.MachineID+"/commands/"+c.ID+"/result", result); err != nil {
		return err
	}
	return s.saveLocked()
}
