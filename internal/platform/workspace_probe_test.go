package platform

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func m1Git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return string(out)
}
func TestWorkspaceProbeGitSubreposLocalFilesAndRoots(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("Git is not installed")
	}
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	workspace := filepath.Join(root, "workspace")
	repo := filepath.Join(workspace, "repo", "backend")
	if err := os.MkdirAll(repo, 0700); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{workspace, repo} {
		m1Git(t, dir, "init", "-b", "main")
		m1Git(t, dir, "config", "remote.origin.url", "https://user:password@example.test/org/repo.git?token=secret")
		m1Git(t, dir, "-c", "user.name=Test", "-c", "user.email=test@example.test", "commit", "--allow-empty", "-m", "fixture")
	}
	if err := os.MkdirAll(filepath.Join(workspace, ".agents", "skills", "demo"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"AGENTS.md", "CLAUDE.md", "mcp.json", ".agents/skills/demo/SKILL.md"} {
		if err := os.WriteFile(filepath.Join(workspace, rel), []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(repo, "dirty.txt"), []byte("modified"), 0600); err != nil {
		t.Fatal(err)
	}
	r := &Runtime{cfg: Config{Roots: []string{root}}, ctx: context.Background()}
	result, err := r.workspaceProbe(Command{Payload: map[string]any{"cwd": workspace}})
	if err != nil {
		t.Fatal(err)
	}
	ws := result.Workspace
	if result.CurrentCwd != workspace || !ws.IsGitRepo || ws.GitBranch != "main" || len(ws.Subrepos) != 1 || ws.Subrepos[0].RelPath != "repo/backend" || ws.Subrepos[0].DirtyCount != 1 || len(ws.Worktrees) != 1 {
		t.Fatalf("probe=%+v workspace=%+v", result, ws)
	}
	if strings.Contains(ws.GitRemoteURL, "password") || strings.Contains(ws.GitRemoteURL, "token") || ws.GitRemoteFingerprint != "example.test/org/repo" {
		t.Fatal(ws.GitInfo)
	}
	if len(ws.LocalFiles.InstructionFiles) != 2 || len(ws.LocalFiles.Skills) != 1 || len(ws.LocalFiles.MCPFiles) != 1 {
		t.Fatal(ws.LocalFiles)
	}
	browse, err := r.workspaceProbe(Command{Payload: map[string]any{}})
	if err != nil {
		t.Fatal(err)
	}
	if len(browse.Entries) != 1 || !browse.Entries[0].HasAgentsMD || browse.Entries[0].SkillCount != 1 {
		t.Fatal(browse)
	}
	if _, err := r.workspaceProbe(Command{Payload: map[string]any{"cwd": t.TempDir()}}); err == nil {
		t.Fatal("accepted outside root")
	}
	if _, err := r.workspaceProbe(Command{Payload: map[string]any{"cwd": root, "scopeCwd": workspace, "projectId": "project_x"}}); err == nil {
		t.Fatal("escaped shared project scope")
	}
	if _, err := r.workspaceProbe(Command{Payload: map[string]any{"cwd": true}}); err == nil {
		t.Fatal("accepted invalid cwd type")
	}
}
func TestWorkspaceProbeRejectsSymlinkEscapes(t *testing.T) {
	root, _ := canonicalDirectory(t.TempDir())
	outside, _ := canonicalDirectory(t.TempDir())
	link := filepath.Join(root, "escape")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlink not permitted: %v", err)
	}
	r := &Runtime{cfg: Config{Roots: []string{root}}, ctx: context.Background()}
	if _, err := r.workspaceProbe(Command{Payload: map[string]any{"cwd": link}}); err == nil {
		t.Fatal("accepted symlink escape")
	}
	result, err := r.workspaceProbe(Command{Payload: map[string]any{"cwd": root}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Entries) != 0 {
		t.Fatal("listed escaped directory")
	}
}
func TestGitRemoteFingerprintTransportNormalization(t *testing.T) {
	for _, remote := range []string{"git@github.com:org/repo.git", "ssh://git@github.com/org/repo.git", "https://user:secret@github.com/org/repo.git?access_token=secret"} {
		clean, fingerprint := gitRemoteIdentity(remote)
		if fingerprint != "github.com/org/repo" || strings.Contains(clean, "secret") {
			t.Fatal(remote, clean, fingerprint)
		}
	}
}

func TestWorkspaceProbeSessionlessDurableDispatch(t *testing.T) {
	root, err := canonicalDirectory(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), "http://localhost")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Enroll("machine_probe", "fixture-node-token"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &Runtime{cfg: Config{Roots: []string{root}}, ctx: ctx, store: s, queues: map[string]chan Command{}, fatal: make(chan error, 1)}
	defer func() { cancel(); r.wg.Wait() }()
	if err := r.dispatch(Command{ID: "command_probe", MachineID: "machine_probe", Type: "workspace_probe", Payload: map[string]any{"cwd": root}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if item, ok := s.First(); ok {
			if !strings.Contains(string(item.Body), `"workspaceProbe"`) || !strings.Contains(string(item.Body), `"ok":true`) {
				t.Fatal(string(item.Body))
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("workspace probe did not produce a durable result")
}
