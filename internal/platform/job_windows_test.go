package platform

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func TestWindowsJobTerminatesOwnedTree(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(executable, "-test.run=^TestWindowsJobPeer$", "--", "job-parent")
	configureProcess(cmd)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = killOwnedProcess(cmd); _ = releaseOwnedProcess(cmd) })
	if err = registerOwnedProcess(cmd); err != nil {
		_ = cmd.Wait()
		t.Fatal(err)
	}
	if _, err = in.Write([]byte("spawn\n")); err != nil {
		t.Fatal(err)
	}
	pidChannel := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(out)
		if scanner.Scan() {
			pidChannel <- scanner.Text()
		}
	}()
	var pidText string
	select {
	case pidText = <-pidChannel:
	case <-time.After(5 * time.Second):
		t.Fatal("owned peer did not create a child")
	}
	pid, err := strconv.ParseUint(pidText, 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	child, err := syscall.OpenProcess(0x00100000, false, uint32(pid))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.CloseHandle(child)
	if err = killOwnedProcess(cmd); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	if err = releaseOwnedProcess(cmd); err != nil {
		t.Fatal(err)
	}
	state, err := syscall.WaitForSingleObject(child, 3000)
	if err != nil || state != 0 {
		t.Fatalf("Job left descendant running: state=%d error=%v", state, err)
	}
}

func TestWindowsJobOwnerExitClosesDescendants(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	owner := exec.Command(executable, "-test.run=^TestWindowsJobPeer$", "--", "job-owner")
	configureProcess(owner)
	out, err := owner.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = owner.Start(); err != nil {
		t.Fatal(err)
	}
	if err = registerOwnedProcess(owner); err != nil {
		_ = owner.Wait()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Process.Kill(); _ = owner.Wait() })
	t.Cleanup(func() { _ = releaseOwnedProcess(owner) })
	pidChannel := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(out)
		if scanner.Scan() {
			pidChannel <- scanner.Text()
		}
	}()
	var text string
	select {
	case text = <-pidChannel:
	case <-time.After(5 * time.Second):
		t.Fatal("Job owner did not report child")
	}
	pid, err := strconv.ParseUint(text, 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	child, err := syscall.OpenProcess(0x00100000, false, uint32(pid))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.CloseHandle(child)
	if err = owner.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = owner.Wait()
	state, err := syscall.WaitForSingleObject(child, 3000)
	if err != nil || state != 0 {
		t.Fatalf("owner exit left Harness running: state=%d error=%v", state, err)
	}
}

func TestWindowsJobPeer(t *testing.T) {
	mode := os.Args[len(os.Args)-1]
	if mode != "job-parent" && mode != "job-child" && mode != "job-owner" {
		return
	}
	if mode == "job-child" {
		for {
			time.Sleep(time.Hour)
		}
	}
	executable, err := os.Executable()
	if err != nil {
		os.Exit(20)
	}
	if mode == "job-parent" {
		scanner := bufio.NewScanner(os.Stdin)
		if !scanner.Scan() {
			os.Exit(21)
		}
	}
	child := exec.Command(executable, "-test.run=^TestWindowsJobPeer$", "--", "job-child")
	if mode == "job-owner" {
		configureProcess(child)
	} else {
		child.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
	}
	if err = child.Start(); err != nil {
		os.Exit(22)
	}
	if mode == "job-owner" {
		if err = registerOwnedProcess(child); err != nil {
			_ = child.Process.Kill()
			os.Exit(23)
		}
	}
	fmt.Println(child.Process.Pid)
	for {
		time.Sleep(time.Hour)
	}
}
