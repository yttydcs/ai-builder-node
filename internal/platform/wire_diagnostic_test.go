package platform

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestWireDiagnosticPeer(t *testing.T) {
	if os.Args[len(os.Args)-1] != "wire-stderr-stall" {
		return
	}
	fmt.Fprintln(os.Stderr, "ACP startup failed: authentication required. token="+os.Getenv("WIRE_DIAGNOSTIC_TEST_TOKEN"))
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
	}
	os.Exit(0)
}

func TestWireSetupDeadlineIncludesRedactedStderr(t *testing.T) {
	const secret = "wire-fixture-token-not-a-real-secret"
	t.Setenv("WIRE_DIAGNOSTIC_TEST_TOKEN", secret)
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	profile := HarnessConfig{ID: "wire-stderr-peer", Protocol: "acp", Command: executable, Args: []string{"-test.run=^TestWireDiagnosticPeer$", "--", "wire-stderr-stall"}}
	wire, err := StartWire(profile, t.TempDir(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		wire.diagnosticMu.Lock()
		ready := strings.Contains(wire.diagnostic, "authentication required")
		wire.diagnosticMu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("explicit protocol peer did not emit its diagnostic")
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = wire.Call(ctx, "initialize", map[string]any{"protocolVersion": 1})
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "authentication required") || !strings.Contains(err.Error(), "[redacted]") || strings.Contains(err.Error(), secret) {
		t.Fatalf("deadline lost its cause or bounded redacted startup diagnostic: %v", err)
	}
}

func TestWireDiagnosticErrorIsBoundedAndPreservesCause(t *testing.T) {
	const secret = "fixture-startup-secret"
	wire := &Wire{diagnostic: secret + " " + strings.Repeat("x", 8000), secrets: []string{secret}}
	err := wire.diagnosticError(context.DeadlineExceeded)
	if !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[redacted]") || len(err.Error()) > 4100 {
		t.Fatalf("unsafe startup diagnostic: length=%d", len(err.Error()))
	}
	wire.diagnostic = ""
	if wire.diagnosticError(context.Canceled) != context.Canceled || wire.diagnosticError(nil) != nil {
		t.Fatal("an empty diagnostic changed the original outcome")
	}
}
