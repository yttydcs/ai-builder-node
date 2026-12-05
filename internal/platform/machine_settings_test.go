package platform

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func settingsCommand(r *Runtime, id string, capacity int, version int64) Command {
	machine, _ := r.store.Credentials()
	return Command{ID: id, MachineID: machine, Type: "machine_settings", Payload: map[string]any{"capacity": capacity, "expectedVersion": version, "instanceId": r.instance, "expiresAt": time.Now().Add(time.Minute)}}
}

func runSettingsCommand(t *testing.T, r *Runtime, c Command) map[string]any {
	t.Helper()
	if err := r.dispatch(c); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		r.store.mu.Lock()
		saved := r.store.data.Commands[c.ID]
		r.store.mu.Unlock()
		if saved.Complete {
			return saved.Result
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("settings worker did not complete")
	return nil
}

func TestMachineSettingsPersistenceCASReplayAndAdmission(t *testing.T) {
	r, _, profile := runtimeSyncFixture(t)
	r.sessions["existing-one"] = &ownedSession{}
	r.sessions["existing-two"] = &ownedSession{}
	command := settingsCommand(r, "settings-one", 1, 0)
	result := runSettingsCommand(t, r, command)
	if !boolValue(result, "ok") {
		t.Fatal("setting failed")
	}
	confirmed := r.store.MachineSettings(2)
	if confirmed.Capacity != 1 || confirmed.SettingsVersion != 1 || len(r.sessions) != 2 {
		t.Fatal("setting did not preserve existing sessions")
	}
	if err := r.open(Command{SessionID: "new-session", Payload: map[string]any{"harnessId": profile.ID, "cwd": r.cfg.Roots[0]}}); err == nil || !strings.Contains(err.Error(), "capacity") {
		t.Fatal("new admission did not enforce lowered capacity")
	}
	runSettingsCommand(t, r, command)
	if r.store.MachineSettings(2) != confirmed {
		t.Fatal("redelivery mutated settings twice")
	}
	failed := runSettingsCommand(t, r, settingsCommand(r, "settings-stale", 3, 0))
	if boolValue(failed, "ok") || stringValue(failed, "settingsErrorCode") != "SETTINGS_CHANGED" {
		t.Fatal("stale version accepted")
	}
	runSettingsCommand(t, r, settingsCommand(r, "settings-noop", 1, 1))
	if r.store.MachineSettings(2).SettingsVersion != 1 {
		t.Fatal("noop incremented version")
	}
	path := r.store.path
	if err := r.store.Close(); err != nil {
		t.Fatal(err)
	}
	resumed, err := OpenStore(path, r.cfg.ControllerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if resumed.MachineSettings(99) != confirmed {
		t.Fatal("restart did not retain the override independently of local default")
	}
	if r.cfg.Capacity != 2 {
		t.Fatal("machine setting modified local configuration")
	}
}

func TestMachineSettingsInvalidPayloadAndAtomicFailure(t *testing.T) {
	r, _, _ := runtimeSyncFixture(t)
	for _, mutation := range []func(map[string]any){func(p map[string]any) { p["roots"] = []string{"/"} }, func(p map[string]any) { p["capacity"] = 0 }, func(p map[string]any) { p["capacity"] = 257 }, func(p map[string]any) { p["capacity"] = 1.5 }, func(p map[string]any) { p["instanceId"] = "another-instance" }, func(p map[string]any) { p["expiresAt"] = time.Now().Add(-time.Second) }, func(p map[string]any) { p["expectedVersion"] = -1 }} {
		command := settingsCommand(r, "invalid-"+randomID(), 1, 0)
		mutation(command.Payload)
		result := runSettingsCommand(t, r, command)
		if boolValue(result, "ok") || r.store.MachineSettings(2).SettingsVersion != 0 {
			t.Fatal("invalid settings were accepted")
		}
	}
	command := settingsCommand(r, "atomic-setting", 1, 0)
	if _, err := r.store.Begin(command, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	originalPath := r.store.path
	r.store.path = t.TempDir() // Rename over a directory must fail before commit.
	if err := r.machineSettings(command); err == nil {
		t.Fatal("failed persistence reported success")
	}
	if r.store.MachineSettings(2).SettingsVersion != 0 {
		t.Fatal("uncommitted capacity leaked into runtime")
	}
	r.store.path = originalPath
	if err := r.machineSettings(command); err != nil {
		t.Fatal(err)
	}
	if r.store.MachineSettings(2).Capacity != 1 {
		t.Fatal("retry after an uncommitted failure did not apply")
	}
	if err := r.store.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatal(err)
	}
	var disk map[string]any
	if json.Unmarshal(raw, &disk) != nil || disk["machineSettings"] == nil {
		t.Fatal("setting and receipt were not persisted")
	}
}

func TestMachineResourcesThrottleUnknownAndZeroAvailable(t *testing.T) {
	now := time.Now().UTC()
	calls := 0
	fail := false
	collector := resourceCollector{model: "Synthetic CPU", logical: 8, now: func() time.Time { return now }, memory: func() (uint64, uint64, error) {
		calls++
		if fail {
			return 0, 0, errors.New("unavailable")
		}
		return 1024, 0, nil
	}}
	first := collector.snapshot()
	if first.AvailableMemoryBytes == nil || *first.AvailableMemoryBytes != 0 || first.TotalMemoryBytes == nil {
		t.Fatal("real zero memory was confused with unknown")
	}
	collector.snapshot()
	if calls != 1 {
		t.Fatal("memory sampled on every heartbeat")
	}
	fail = true
	now = now.Add(6 * time.Second)
	unknown := collector.snapshot()
	if unknown.TotalMemoryBytes != nil || unknown.AvailableMemoryBytes != nil || unknown.CPUModel != "Synthetic CPU" || unknown.LogicalCPUCount != 8 {
		t.Fatal("failed metric fabricated zeros or removed independent CPU metadata")
	}
	data, _ := json.Marshal(unknown)
	if strings.Contains(string(data), "MemoryBytes") {
		t.Fatal("unknown memory serialized as measured")
	}
}

func TestMachineSettingsVersionOverflowDoesNotWrap(t *testing.T) {
	r, _, _ := runtimeSyncFixture(t)
	r.store.mu.Lock()
	r.store.data.MachineSettings = &MachineSettingsResult{Capacity: 2, SettingsVersion: maximumSettingsVersion}
	r.store.mu.Unlock()
	failed := runSettingsCommand(t, r, settingsCommand(r, "version-full", 1, maximumSettingsVersion))
	if boolValue(failed, "ok") || stringValue(failed, "settingsErrorCode") != "SETTINGS_VERSION_EXHAUSTED" {
		t.Fatal("settings version overflow was accepted")
	}
	noop := runSettingsCommand(t, r, settingsCommand(r, "version-noop", 2, maximumSettingsVersion))
	if !boolValue(noop, "ok") || r.store.MachineSettings(1).SettingsVersion != maximumSettingsVersion {
		t.Fatal("maximum-version noop was not stable")
	}
}
