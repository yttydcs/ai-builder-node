package platform

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestCodexCatalogDefaultFromEffectiveConfiguration(t *testing.T) {
	for _, test := range []struct {
		mode        string
		wantDefault string
		wantWarning string
	}{
		{"codex", "m0", ""},
		{"codex-default-configured", "m123", ""},
		{"codex-default-unavailable", "", `"configured-not-listed" is not present`},
		{"codex-default-unconfigured", "m0", ""},
		{"codex-default-empty", "m0", ""},
		{"codex-default-no-recommendation", "", "did not specify a default model"},
		{"codex-default-multiple-recommendations", "", "did not specify a default model"},
		{"codex-default-invalid-model", "", "returned an invalid model"},
		{"codex-default-invalid-identity", "", "returned an invalid model"},
		{"codex-default-invalid-config", "", "returned an invalid configuration"},
		{"codex-default-read-error", "", "config/read failed"},
	} {
		t.Run(test.mode, func(t *testing.T) {
			cwd := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			result, err := inspectCodex(ctx, nativeCatalogProfile(t, "codex-app-server", test.mode), cwd, InspectionRequest{Kind: "catalog"})
			if err != nil || len(result.Models) != 125 || !result.Capabilities.Models || !result.Capabilities.ModelSelection {
				t.Fatalf("default inspection lost the available catalog: %#v %v", result, err)
			}
			if got := currentCatalogModel(result.Models); got != test.wantDefault {
				t.Fatalf("default = %q, want %q", got, test.wantDefault)
			}
			defaultCount := 0
			for _, model := range result.Models {
				if model.IsDefault {
					defaultCount++
					if model.ID != test.wantDefault {
						t.Fatal("recommended model was retained as the effective default")
					}
				}
			}
			warnings := strings.Join(result.Warnings, "\n")
			if strings.Contains(warnings, "fixture-private-config-detail") {
				t.Fatal("native config diagnostics escaped into the catalog")
			}
			if test.wantDefault == "" {
				if defaultCount != 0 || result.Catalog != nil || len(result.ConfigOptions) != 0 || !strings.Contains(warnings, test.wantWarning) {
					t.Fatalf("unknown default was invented or its warning was lost: %#v", result)
				}
			} else {
				defaults := configCurrentValues(result.ConfigOptions)
				if defaultCount != 1 || result.Catalog == nil || result.Catalog.ModelID != test.wantDefault || len(result.ConfigOptions) != 2 || defaults["reasoning_effort"] == "" || defaults["permission_mode"] != "workspace_write" || warnings != "" {
					t.Fatalf("effective default settings were not attached: catalog=%+v, defaultCount=%d, options=%+v, warnings=%q", result.Catalog, defaultCount, result.ConfigOptions, warnings)
				}
			}
			reads := 0
			for _, call := range catalogCalls(t, cwd) {
				method := stringValue(call, "method")
				if method == "config/read" {
					reads++
					params := objectValue(call, "params")
					if params["cwd"] != cwd || params["includeLayers"] != false {
						t.Fatal("effective config was not scoped to the inspected cwd")
					}
				}
				if method == "thread/start" || method == "thread/resume" || method == "turn/start" || method == "config/write" {
					t.Fatalf("catalog inspection changed native state through %q", method)
				}
			}
			if reads != 1 {
				t.Fatalf("config/read calls = %d, want 1", reads)
			}
		})
	}
}

func TestCodexDefaultReasoningUsesEffectiveModel(t *testing.T) {
	for _, test := range []struct {
		name, mode, model, effort string
		wantError, wantConfigRead bool
	}{
		{"configured", "codex-default-configured", "", "configured-effort", false, true},
		{"recommended-is-not-current", "codex-default-configured", "", "recommended-effort", true, true},
		{"unavailable", "codex-default-unavailable", "", "recommended-effort", true, true},
		{"unconfigured", "codex-default-unconfigured", "", "recommended-effort", false, true},
		{"empty", "codex-default-empty", "", "recommended-effort", false, true},
		{"unconfigured-wrong-effort", "codex-default-unconfigured", "", "configured-effort", true, true},
		{"no-recommendation", "codex-default-no-recommendation", "", "recommended-effort", true, true},
		{"multiple-recommendations", "codex-default-multiple-recommendations", "", "recommended-effort", true, true},
		{"read-error", "codex-default-read-error", "", "recommended-effort", true, true},
		{"explicit-model", "codex-default-read-error", "m0", "recommended-effort", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			cwd := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			wire, _, err := startInspectionWire(ctx, nativeCatalogProfile(t, "codex-app-server", test.mode), cwd, false)
			if err != nil {
				t.Fatal(err)
			}
			defer wire.Close()
			codex := &Codex{cwd: cwd, wire: wire}
			effort, err := codex.selectedConfig(ctx, test.model, map[string]string{"reasoning_effort": test.effort})
			if (err != nil) != test.wantError || !test.wantError && effort != test.effort {
				t.Fatalf("reasoning choice = %q, %v", effort, err)
			}
			reads := 0
			for _, call := range catalogCalls(t, cwd) {
				if stringValue(call, "method") == "config/read" {
					reads++
				}
			}
			if (reads == 1) != test.wantConfigRead || reads > 1 {
				t.Fatalf("unexpected effective-default lookups: %d", reads)
			}
		})
	}
}

func TestCodexOpenPreservesNativeDefaultSelection(t *testing.T) {
	cwd := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	adapter, err := NewCodex(nativeCatalogProfile(t, "codex-app-server", "codex-default-configured"), cwd, func(string, string, map[string]any) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer adapter.Close()
	if _, _, err = adapter.Open(ctx, ""); err != nil {
		t.Fatal(err)
	}
	starts := 0
	for _, call := range catalogCalls(t, cwd) {
		if stringValue(call, "method") == "thread/start" {
			starts++
			if _, overridden := objectValue(call, "params")["model"]; overridden {
				t.Fatal("omitting the model replaced the native configured default")
			}
		}
	}
	if starts != 1 {
		t.Fatalf("thread/start calls = %d, want 1", starts)
	}
}
