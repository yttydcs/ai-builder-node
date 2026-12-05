package platform

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func buildTestSkillTarGz(t *testing.T, files map[string]struct {
	content string
	mode    int64
}) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)
	for rel, spec := range files {
		raw := []byte(spec.content)
		if err := tw.WriteHeader(&tar.Header{
			Name:     rel,
			Size:     int64(len(raw)),
			Mode:     spec.mode,
			Typeflag: tar.TypeReg,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), hex.EncodeToString(sum[:])
}

func TestStageCloudSkillsSyncsToNodeDirCachesAndFormatsPrompt(t *testing.T) {
	archiveBytes, archiveHash := buildTestSkillTarGz(t, map[string]struct {
		content string
		mode    int64
	}{
		"SKILL.md":          {content: "---\nname: ops-diag\ndescription: Ops diagnostics\n---\n\n# Ops Diag\nRun `python scripts/check.py`.", mode: 0o644},
		"scripts/check.py":  {content: "print('diag ok')\n", mode: 0o755},
		"references/faq.md": {content: "## FAQ\nAll good.\n", mode: 0o644},
	})

	var downloads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/node/commands/cmd_1/cloud-skills/resource_skill1" || r.URL.Path == "/api/v1/node/commands/cmd_2/cloud-skills/resource_skill1" {
			downloads.Add(1)
			w.Header().Set("Content-Type", "application/gzip")
			_, _ = w.Write(archiveBytes)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	tmp := t.TempDir()
	store, err := OpenStore(filepath.Join(tmp, "node-state.json"), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.data.MachineID = "machine_1"
	store.data.NodeToken = "node_tok_1"
	rt := &Runtime{
		store:  store,
		client: NewClient(srv.URL, store),
	}

	items := []CloudSkillPayload{{
		ID:          "resource_skill1",
		Slug:        "ops-diag",
		Name:        "运维诊断包",
		ArchiveHash: archiveHash,
		ArchiveSize: int64(len(archiveBytes)),
		FileCount:   3,
	}}

	// Turn 1: downloads & extracts into node-state.json.cloud-skills/...
	staged1, err := rt.stageCloudSkills(context.Background(), Command{ID: "cmd_1", SessionID: "sess_1"}, items)
	if err != nil {
		t.Fatalf("stageCloudSkills turn 1 failed: %v", err)
	}
	if downloads.Load() != 1 || len(staged1) != 1 {
		t.Fatalf("expected 1 download and 1 staged skill, got downloads=%d staged=%d", downloads.Load(), len(staged1))
	}
	if !strings.Contains(staged1[0].Dir, "node-state.json.cloud-skills") {
		t.Fatalf("expected skill staged inside node-state.json.cloud-skills, got %s", staged1[0].Dir)
	}
	if _, err := os.Stat(filepath.Join(staged1[0].Dir, "scripts", "check.py")); err != nil {
		t.Fatalf("expected extracted script in staged dir: %v", err)
	}

	// Turn 2 with unchanged hash: 0ms cache hit, 0 network downloads!
	staged2, err := rt.stageCloudSkills(context.Background(), Command{ID: "cmd_2", SessionID: "sess_1"}, items)
	if err != nil {
		t.Fatalf("stageCloudSkills turn 2 failed: %v", err)
	}
	if downloads.Load() != 1 || staged2[0].Dir != staged1[0].Dir {
		t.Fatalf("expected cache hit with 0 extra downloads, got downloads=%d", downloads.Load())
	}

	formatted := formatCloudSkillsPrompt("用 $ops-diag 排查一下", staged2)
	if !strings.Contains(formatted, `<cloud_skill slug="ops-diag"`) || !strings.Contains(formatted, "scripts/check.py") || !strings.HasSuffix(formatted, "用 $ops-diag 排查一下") {
		t.Fatalf("unexpected formatted prompt:\n%s", formatted)
	}
}

func TestCloudSkillCacheConcurrentPublicationKeepsOlderVersion(t *testing.T) {
	makeArchive := func(text string) ([]byte, string) {
		return buildTestSkillTarGz(t, map[string]struct {
			content string
			mode    int64
		}{"SKILL.md": {text, 0644}})
	}
	oldArchive, oldHash := makeArchive("# old")
	newArchive, newHash := makeArchive("# new")
	var requests atomic.Int32
	bothRequested := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/cmd_old/") {
			_, _ = w.Write(oldArchive)
			return
		}
		if requests.Add(1) == 2 {
			close(bothRequested)
		}
		select {
		case <-bothRequested:
			_, _ = w.Write(newArchive)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rt := &Runtime{store: store, client: NewClient(srv.URL, store)}
	old := CloudSkillPayload{ID: "resource_skill", Slug: "example", ArchiveHash: oldHash, ArchiveSize: int64(len(oldArchive)), FileCount: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	oldResult, err := rt.stageCloudSkills(ctx, Command{ID: "cmd_old", SessionID: "session_old"}, []CloudSkillPayload{old})
	if err != nil {
		t.Fatal(err)
	}

	current := old
	current.ArchiveHash, current.ArchiveSize = newHash, int64(len(newArchive))
	type result struct {
		items []StagedCloudSkill
		err   error
	}
	results := make(chan result, 2)
	for i := range 2 {
		go func() {
			items, err := rt.stageCloudSkills(ctx, Command{ID: fmt.Sprintf("cmd_%d", i), SessionID: fmt.Sprintf("session_%d", i)}, []CloudSkillPayload{current})
			results <- result{items, err}
		}()
	}
	var sharedDir string
	for range 2 {
		res := <-results
		if res.err != nil || len(res.items) != 1 || res.items[0].MainMarkdown != "# new" {
			t.Fatalf("concurrent staging returned %+v", res)
		}
		if sharedDir != "" && sharedDir != res.items[0].Dir {
			t.Fatal("identical archives published different cache directories")
		}
		sharedDir = res.items[0].Dir
	}
	if raw, err := os.ReadFile(filepath.Join(oldResult[0].Dir, "SKILL.md")); err != nil || string(raw) != "# old" {
		t.Fatalf("another publication removed the older skill: %q %v", raw, err)
	}
	if temp, err := filepath.Glob(filepath.Join(cloudSkillStoragePath(store.path), ".stage-*")); err != nil || len(temp) != 0 {
		t.Fatalf("temporary staging was not cleaned up: %v %v", temp, err)
	}
	if err := os.WriteFile(filepath.Join(sharedDir, "SKILL.md"), []byte("# bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.stageCloudSkills(ctx, Command{ID: "cmd_tampered"}, []CloudSkillPayload{current}); err == nil {
		t.Fatal("accepted a cache file with changed contents")
	}
}

func TestExtractCloudSkillRejectsUnsafeArchives(t *testing.T) {
	for _, bad := range []tar.Header{
		{Name: "../escape", Typeflag: tar.TypeReg},
		{Name: "/absolute", Typeflag: tar.TypeReg},
		{Name: "C:/escape", Typeflag: tar.TypeReg},
		{Name: "file:stream", Typeflag: tar.TypeReg},
		{Name: "con.txt", Typeflag: tar.TypeReg},
		{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "../escape"},
		{Name: "hardlink", Typeflag: tar.TypeLink, Linkname: "SKILL.md"},
		{Name: "docs", Typeflag: tar.TypeDir},
		{Name: "skill.md", Typeflag: tar.TypeReg},
		{Name: "SKILL.md/child", Typeflag: tar.TypeReg},
	} {
		t.Run(bad.Name, func(t *testing.T) {
			var raw bytes.Buffer
			gz := gzip.NewWriter(&raw)
			tw := tar.NewWriter(gz)
			main := []byte("# Skill")
			if err := tw.WriteHeader(&tar.Header{Name: "SKILL.md", Typeflag: tar.TypeReg, Size: int64(len(main))}); err != nil {
				t.Fatal(err)
			}
			if _, err := tw.Write(main); err != nil {
				t.Fatal(err)
			}
			if err := tw.WriteHeader(&bad); err != nil {
				t.Fatal(err)
			}
			if err := tw.Close(); err != nil {
				t.Fatal(err)
			}
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
			parent := t.TempDir()
			dest := filepath.Join(parent, "dest")
			if _, _, err := unpackPulledSkill(raw.Bytes(), dest); err == nil {
				t.Fatal("unsafe archive was accepted")
			}
			if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
				t.Fatalf("failed extraction left files behind: %v %v", entries, err)
			}
		})
	}
}

func TestCloudSkillExtractionValidatesTrailerAndPermissions(t *testing.T) {
	raw, _ := buildTestSkillTarGz(t, map[string]struct {
		content string
		mode    int64
	}{"SKILL.md": {"# Safe", 0644}, "scripts/run.sh": {"echo ok", 07777}})
	parent := t.TempDir()
	dir, _, err := unpackPulledSkill(raw, filepath.Join(parent, "valid"))
	if err != nil {
		t.Fatal(err)
	}
	for rel, want := range map[string]os.FileMode{".": 0700, "SKILL.md": 0600, "scripts/run.sh": 0700} {
		target := filepath.Join(dir, filepath.FromSlash(rel))
		info, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" && info.Mode()&(os.ModePerm|os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != want {
			t.Fatalf("%s: mode %v; want %v", rel, info.Mode(), want)
		}
	}
	if runtime.GOOS == "windows" {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkPrivateFile(dir, info); err != nil {
			t.Fatalf("extraction directory lacks a restrictive ACL: %v", err)
		}
	}
	if _, _, err := unpackPulledSkill(raw[:len(raw)-4], filepath.Join(parent, "truncated")); err == nil {
		t.Fatal("archive with truncated gzip trailer was accepted")
	}
	if _, _, err := unpackPulledSkill(append(raw, 0), filepath.Join(parent, "trailing")); err == nil {
		t.Fatal("archive with trailing compressed input was accepted")
	}
}

func TestCloudSkillPullRefusesLinkedDestinationParent(t *testing.T) {
	parent := t.TempDir()
	outside := t.TempDir()
	link := filepath.Join(parent, "linked")
	if runtime.GOOS == "windows" {
		// Junctions exercise Windows reparse points without symlink elevation.
		cmd := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
			"New-Item -ItemType Junction -Path $env:AIB_TEST_LINK -Target $env:AIB_TEST_LINK_TARGET -ErrorAction Stop | Out-Null")
		cmd.Env = append(os.Environ(), "AIB_TEST_LINK="+link, "AIB_TEST_LINK_TARGET="+outside)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("create directory junction: %v %s", err, output)
		}
	} else if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	raw, _ := buildTestSkillTarGz(t, map[string]struct {
		content string
		mode    int64
	}{"SKILL.md": {"# Test", 0644}})
	if _, _, err := unpackPulledSkill(raw, filepath.Join(link, "new")); err == nil {
		t.Fatal("extracted through a symlink")
	}
	if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
		t.Fatalf("files appeared outside the destination: %v %v", entries, err)
	}
}
