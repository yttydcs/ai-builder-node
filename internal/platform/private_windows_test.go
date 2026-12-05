package platform

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestWindowsPrivateFileACLReadable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private-state.json")
	want := []byte(`{"kind":"private-test","value":"保留原文"}`)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := protectPrivateFile(path); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if _, err = file.Write(want); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = checkPrivateFile(path, info); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("ACL protection changed state bytes")
	}
}

func TestWindowsPrivateFileRejectsBroadACLWithoutMutation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "unsafe-existing-state.json")
	want := []byte(`{"existing":"must not change"}`)
	if err := os.WriteFile(path, want, 0600); err != nil {
		t.Fatal(err)
	}
	owner, err := currentPrivateSID()
	if err != nil {
		t.Fatal(err)
	}
	if err = setPrivateDACL(path, fmt.Sprintf("D:P(A;;FA;;;%s)(A;;FR;;;WD)", owner)); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = checkPrivateFile(path, info); err == nil {
		t.Fatal("Everyone read access was accepted for private state")
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("rejected existing state bytes were modified")
	}
	if err = checkPrivateFile(path, info); err == nil {
		t.Fatal("unsafe existing ACL was silently repaired")
	}
}
