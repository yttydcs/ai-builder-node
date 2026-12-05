package platform

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	maxNodeCloudSkillBundleBytes = 8 << 20
	// Leave room for tar headers, padding and gzip framing on incompressible files.
	maxNodeCloudSkillArchiveBytes = maxNodeCloudSkillBundleBytes + (1 << 20)
	maxNodeCloudSkillFiles        = 64
	maxInlineSkillMarkdownBytes   = 32 << 10
)

var (
	nodeCloudSkillSlugPattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$`)
	hexSHA256Pattern          = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type CloudSkillFileMeta struct {
	Path       string `json:"path"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
	Executable bool   `json:"executable,omitempty"`
	IsText     bool   `json:"isText"`
}

type CloudSkillPayload struct {
	ID          string               `json:"id"`
	Slug        string               `json:"slug"`
	Name        string               `json:"name"`
	Description string               `json:"description,omitempty"`
	ProjectID   string               `json:"projectId,omitempty"`
	ArchiveHash string               `json:"archiveHash"`
	ArchiveSize int64                `json:"archiveSize"`
	FileCount   int                  `json:"fileCount"`
	Files       []CloudSkillFileMeta `json:"files,omitempty"`
}

type StagedCloudSkill struct {
	ID             string
	Slug           string
	Name           string
	Dir            string
	MainMarkdown   string
	MarkdownCapped bool
	Files          []CloudSkillFileMeta
}

func validNodeCloudSkillPath(rel string) bool {
	if rel == "" || len(rel) > 240 || !utf8.ValidString(rel) || strings.HasPrefix(rel, "/") || strings.HasSuffix(rel, "/") || strings.ContainsRune(rel, '\\') {
		return false
	}
	for _, ch := range rel {
		if unicode.IsControl(ch) || strings.ContainsRune(`<>:"|?*`, ch) {
			return false
		}
	}
	parts := strings.Split(rel, "/")
	if len(parts) > 6 {
		return false
	}
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || strings.TrimSpace(seg) != seg || strings.HasSuffix(seg, ".") || len(seg) > 120 {
			return false
		}
		base := strings.ToUpper(strings.TrimRight(strings.SplitN(seg, ".", 2)[0], " "))
		if base == "CON" || base == "PRN" || base == "AUX" || base == "NUL" || base == "CONIN$" || base == "CONOUT$" {
			return false
		}
		if len(base) > 3 && (strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT")) {
			digit, width := utf8.DecodeRuneInString(base[3:])
			if len(base) == 3+width && strings.ContainsRune("123456789\u00b9\u00b2\u00b3", digit) {
				return false
			}
		}
	}
	return true
}

type cloudSkillPathEntry struct {
	path string
	file bool
}

// Track implicit directories too, so every accepted bundle has the same layout
// on case-sensitive and case-insensitive filesystems.
func addCloudSkillPath(seen map[string]cloudSkillPathEntry, rel string) bool {
	for current := rel; current != "."; current = path.Dir(current) {
		key := strings.ToUpper(current)
		entry := cloudSkillPathEntry{path: current, file: current == rel}
		if prior, ok := seen[key]; ok && (prior != entry || entry.file) {
			return false
		}
		seen[key] = entry
	}
	return true
}

func decodeCloudSkills(value any) ([]CloudSkillPayload, error) {
	if value == nil {
		return nil, nil
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var skills []CloudSkillPayload
	if err := json.Unmarshal(raw, &skills); err != nil {
		return nil, errors.New("cloudSkills must be an array of cloud skill metadata")
	}
	if len(skills) > 16 {
		return nil, errors.New("at most 16 cloud skills are supported per prompt")
	}
	seen := map[string]bool{}
	for _, sk := range skills {
		if !safeID.MatchString(sk.ID) || seen[sk.ID] {
			return nil, errors.New("cloudSkills require unique safe IDs")
		}
		if !nodeCloudSkillSlugPattern.MatchString(sk.Slug) || !hexSHA256Pattern.MatchString(sk.ArchiveHash) || sk.ArchiveSize <= 0 || sk.ArchiveSize > maxNodeCloudSkillArchiveBytes || sk.FileCount < 1 || sk.FileCount > maxNodeCloudSkillFiles {
			return nil, errors.New("cloudSkills contain invalid slug, hash, archive size, or file count")
		}
		seen[sk.ID] = true
	}
	return skills, nil
}

func (c *Client) DownloadCommandCloudSkill(ctx context.Context, commandID, skillID string, expectedSize int64, expectedHash string) ([]byte, error) {
	if !safeID.MatchString(commandID) || !safeID.MatchString(skillID) || expectedSize <= 0 || expectedSize > maxNodeCloudSkillArchiveBytes || !hexSHA256Pattern.MatchString(expectedHash) {
		return nil, errors.New("invalid cloud skill download metadata")
	}
	_, token := c.store.Credentials()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/node/commands/"+commandID+"/cloud-skills/"+skillID, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download cloud skill: %w", err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusConflict, http.StatusNotFound:
		return nil, &ControllerError{Status: resp.StatusCode, Code: "CLOUD_SKILL_UNAVAILABLE", Message: "the queued cloud skill version is no longer available; send a new message to use the current version"}
	default:
		return nil, &ControllerError{Status: resp.StatusCode, Code: "CLOUD_SKILL_DOWNLOAD_FAILED", Message: "controller rejected the cloud skill download"}
	}
	if resp.ContentLength >= 0 && resp.ContentLength != expectedSize {
		return nil, errors.New("cloud skill archive content length does not match metadata")
	}
	return readCloudSkillArchive(resp, expectedSize, expectedHash)
}

func readCloudSkillArchive(resp *http.Response, expectedSize int64, expectedHash string) ([]byte, error) {
	if !hexSHA256Pattern.MatchString(expectedHash) || expectedSize < -1 || expectedSize > maxNodeCloudSkillArchiveBytes {
		return nil, errors.New("invalid cloud skill archive size or SHA-256")
	}
	limit := int64(maxNodeCloudSkillArchiveBytes)
	if expectedSize >= 0 {
		limit = expectedSize
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit || expectedSize >= 0 && int64(len(data)) != expectedSize {
		return nil, errors.New("cloud skill archive size does not match metadata")
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != expectedHash {
		return nil, errors.New("cloud skill archive SHA-256 mismatch")
	}
	return data, nil
}

// The caller owns a freshly created, private destination directory.
func extractCloudSkillArchiveToDir(archiveBytes []byte, destSkillDir string) ([]CloudSkillFileMeta, error) {
	if len(archiveBytes) > maxNodeCloudSkillArchiveBytes {
		return nil, errors.New("cloud skill archive exceeds maximum compressed size")
	}
	root, err := os.OpenRoot(destSkillDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	compressed := bytes.NewReader(archiveBytes)
	gzr, err := gzip.NewReader(compressed)
	if err != nil {
		return nil, err
	}
	defer gzr.Close()
	gzr.Multistream(false)
	boundedTar := &io.LimitedReader{R: gzr, N: maxNodeCloudSkillArchiveBytes + 1}
	tr := tar.NewReader(boundedTar)
	seen := map[string]cloudSkillPathEntry{}
	var files []CloudSkillFileMeta
	var totalBytes int64
	foundMain := false
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag != tar.TypeReg {
			return nil, errors.New("cloud skill archive contains unsupported entry type")
		}
		rel := strings.TrimPrefix(hdr.Name, "./")
		if !validNodeCloudSkillPath(rel) || !addCloudSkillPath(seen, rel) {
			return nil, fmt.Errorf("cloud skill archive contains an unsafe or conflicting path: %q", rel)
		}
		if len(files) >= maxNodeCloudSkillFiles {
			return nil, errors.New("cloud skill archive exceeds maximum file count")
		}
		if hdr.Size < 0 || hdr.Size > maxNodeCloudSkillBundleBytes-totalBytes {
			return nil, errors.New("cloud skill archive exceeds maximum uncompressed size")
		}
		raw, err := io.ReadAll(tr)
		if err != nil {
			return nil, err
		}
		totalBytes += int64(len(raw))
		isText := utf8.Valid(raw) && bytes.IndexByte(raw, 0) < 0
		if rel == "SKILL.md" {
			if !isText || len(bytes.TrimSpace(raw)) == 0 {
				return nil, errors.New("SKILL.md must be non-empty UTF-8 text")
			}
			foundMain = true
		}
		local := filepath.FromSlash(rel)
		if err := root.MkdirAll(filepath.Dir(local), 0700); err != nil {
			return nil, err
		}
		isExec := hdr.Mode&0o111 != 0
		perm := os.FileMode(0600)
		if isExec {
			perm = 0700
		}
		file, err := root.OpenFile(local, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
		if err != nil {
			return nil, err
		}
		_, writeErr := file.Write(raw)
		if err := errors.Join(writeErr, file.Chmod(perm), file.Close()); err != nil {
			return nil, err
		}
		sum := sha256.Sum256(raw)
		files = append(files, CloudSkillFileMeta{
			Path:       rel,
			Size:       int64(len(raw)),
			SHA256:     hex.EncodeToString(sum[:]),
			Executable: isExec,
			IsText:     isText,
		})
	}
	// Read through the gzip trailer, checking its checksum and rejecting appended data.
	trailing, err := io.Copy(io.Discard, boundedTar)
	if err != nil {
		return nil, err
	}
	if boundedTar.N == 0 || trailing != 0 || compressed.Len() != 0 {
		return nil, errors.New("cloud skill archive has trailing data or exceeds the tar size limit")
	}
	if !foundMain {
		return nil, errors.New("cloud skill archive is missing SKILL.md")
	}
	return files, nil
}

func cloudSkillStoragePath(statePath string) string {
	return statePath + ".cloud-skills"
}

func readCloudSkillCacheFile(name string, limit int64) ([]byte, error) {
	if err := syncCheckPath(name); err != nil {
		return nil, err
	}
	info, err := os.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, fmt.Errorf("invalid cloud skill cache file %q", filepath.Base(name))
	}
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err == nil && int64(len(raw)) > limit {
		err = fmt.Errorf("cloud skill cache file %q exceeds its size limit", filepath.Base(name))
	}
	return raw, err
}

func cloudSkillDirectoryName(slug string) string {
	if !validNodeCloudSkillPath(slug) {
		return "skill-" + slug // A valid slug may still be a Windows device name.
	}
	return slug
}

func readStagedCloudSkill(versionDir string, item CloudSkillPayload) (StagedCloudSkill, error) {
	var result StagedCloudSkill
	if err := syncCheckPath(versionDir); err != nil {
		return result, err
	}
	info, err := os.Lstat(versionDir)
	if err != nil {
		return result, err
	}
	if !info.IsDir() {
		return result, errors.New("cloud skill cache version must be a directory")
	}
	if err := checkPrivateFile(versionDir, info); err != nil {
		return result, err
	}
	manifest, err := readCloudSkillCacheFile(filepath.Join(versionDir, ".files.json"), 128<<10)
	if err != nil {
		return result, err
	}
	if err := json.Unmarshal(manifest, &result.Files); err != nil {
		return result, fmt.Errorf("invalid cloud skill cache manifest: %w", err)
	}
	if len(result.Files) == 0 || len(result.Files) > maxNodeCloudSkillFiles || item.FileCount != len(result.Files) {
		return result, errors.New("cloud skill file count differs from the command metadata")
	}
	result.ID, result.Slug, result.Name = item.ID, item.Slug, item.Name
	result.Dir = filepath.Join(versionDir, cloudSkillDirectoryName(item.Slug))
	seen := map[string]cloudSkillPathEntry{}
	remaining := int64(maxNodeCloudSkillBundleBytes)
	var main []byte
	for _, f := range result.Files {
		if !validNodeCloudSkillPath(f.Path) || !addCloudSkillPath(seen, f.Path) {
			return result, errors.New("cloud skill cache manifest contains an unsafe or conflicting path")
		}
		if f.Size < 0 || f.Size > remaining || !hexSHA256Pattern.MatchString(f.SHA256) {
			return result, errors.New("cloud skill cache manifest contains invalid size or hash")
		}
		remaining -= f.Size
		raw, err := readCloudSkillCacheFile(filepath.Join(result.Dir, filepath.FromSlash(f.Path)), f.Size)
		if err != nil {
			return result, err
		}
		sum := sha256.Sum256(raw)
		if int64(len(raw)) != f.Size || hex.EncodeToString(sum[:]) != f.SHA256 {
			return result, fmt.Errorf("cloud skill cache file %q has changed", f.Path)
		}
		if f.Path == "SKILL.md" {
			main = raw
		}
	}
	if len(item.Files) > 0 && !slices.Equal(result.Files, item.Files) {
		return result, errors.New("cloud skill cache manifest differs from the command metadata")
	}
	if len(main) == 0 {
		return result, errors.New("cloud skill cache manifest is missing SKILL.md")
	}
	if len(main) > maxInlineSkillMarkdownBytes {
		cut := maxInlineSkillMarkdownBytes
		for cut > 0 && !utf8.RuneStart(main[cut]) {
			cut--
		}
		main = main[:cut]
		result.MarkdownCapped = true
	}
	result.MainMarkdown = string(main)
	return result, nil
}

func makePrivateSkillTempDir(parent, pattern string) (string, error) {
	dir, err := os.MkdirTemp(parent, pattern)
	if err != nil {
		return "", err
	}
	if err := protectPrivateDirectory(dir); err != nil {
		return "", errors.Join(err, os.Remove(dir))
	}
	return dir, nil
}

func (r *Runtime) stageCloudSkill(ctx context.Context, commandID, baseDir string, item CloudSkillPayload) (_ StagedCloudSkill, resultErr error) {
	key := sha256.Sum256([]byte(item.ID + "\x00" + item.ArchiveHash + "\x00" + item.Slug))
	versionDir := filepath.Join(baseDir, "v2-"+hex.EncodeToString(key[:]))
	if _, err := os.Lstat(versionDir); err == nil {
		return readStagedCloudSkill(versionDir, item)
	} else if !errors.Is(err, os.ErrNotExist) {
		return StagedCloudSkill{}, err
	}

	archive, err := r.client.DownloadCommandCloudSkill(ctx, commandID, item.ID, item.ArchiveSize, item.ArchiveHash)
	if err != nil {
		return StagedCloudSkill{}, err
	}
	stageDir, err := makePrivateSkillTempDir(baseDir, ".stage-")
	if err != nil {
		return StagedCloudSkill{}, err
	}
	// Only ever remove the temporary directory owned by this invocation. A
	// published version may still be in use by a running session or its tools.
	defer func() {
		if stageDir != "" {
			resultErr = errors.Join(resultErr, os.RemoveAll(stageDir))
		}
	}()
	skillDir := filepath.Join(stageDir, cloudSkillDirectoryName(item.Slug))
	if err := os.Mkdir(skillDir, 0700); err != nil {
		return StagedCloudSkill{}, err
	}
	files, err := extractCloudSkillArchiveToDir(archive, skillDir)
	if err != nil {
		return StagedCloudSkill{}, err
	}
	if len(files) != item.FileCount || len(item.Files) > 0 && !slices.Equal(files, item.Files) {
		return StagedCloudSkill{}, errors.New("extracted cloud skill manifest differs from the command metadata")
	}
	manifest, err := json.Marshal(files)
	if err != nil {
		return StagedCloudSkill{}, err
	}
	if err := os.WriteFile(filepath.Join(stageDir, ".files.json"), manifest, 0600); err != nil {
		return StagedCloudSkill{}, err
	}
	if err := os.Rename(stageDir, versionDir); err != nil {
		// On Windows and Unix, a populated directory cannot be replaced by
		// this rename. A concurrent publisher may already have won.
		result, cacheErr := readStagedCloudSkill(versionDir, item)
		if cacheErr != nil {
			return StagedCloudSkill{}, errors.Join(err, cacheErr)
		}
		return result, nil
	}
	stageDir = ""
	return readStagedCloudSkill(versionDir, item)
}

func (r *Runtime) stageCloudSkills(ctx context.Context, c Command, items []CloudSkillPayload) ([]StagedCloudSkill, error) {
	if len(items) == 0 {
		return nil, nil
	}
	baseDir := cloudSkillStoragePath(r.store.path)
	if err := syncCheckPath(baseDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(baseDir, 0700); err != nil {
		return nil, err
	}
	out := make([]StagedCloudSkill, 0, len(items))
	for _, item := range items {
		staged, err := r.stageCloudSkill(ctx, c.ID, baseDir, item)
		if err != nil {
			return nil, fmt.Errorf("stage cloud skill %q: %w", item.Slug, err)
		}
		out = append(out, staged)
	}
	return out, nil
}

func formatCloudSkillsPrompt(userText string, skills []StagedCloudSkill) string {
	if len(skills) == 0 {
		return userText
	}
	var b strings.Builder
	b.WriteString("<cloud_skills>\n")
	b.WriteString("The user explicitly invoked the following AI Builder Cloud Skill(s) via `$slug` for this turn. Each skill package has already been synced to the local Node directory (`dir`) below. Follow its `SKILL.md` instructions, read supporting files under `dir` when needed, and run helper scripts under `dir` from your workspace working directory when instructed:\n")
	for _, sk := range skills {
		fmt.Fprintf(&b, "<cloud_skill slug=%q name=%q dir=%q>\n", sk.Slug, sk.Name, sk.Dir)
		if len(sk.Files) > 0 {
			b.WriteString("Synced package files:\n")
			for _, f := range sk.Files {
				execNote := ""
				if f.Executable {
					execNote = ", executable"
				}
				fmt.Fprintf(&b, "- %s (%d bytes%s)\n", f.Path, f.Size, execNote)
			}
		}
		b.WriteString("\n<skill_instructions path=\"SKILL.md\">\n")
		b.WriteString(strings.TrimSpace(sk.MainMarkdown))
		if sk.MarkdownCapped {
			fmt.Fprintf(&b, "\n\n[Truncated at 32 KiB; read full %s for remaining instructions.]", filepath.Join(sk.Dir, "SKILL.md"))
		}
		b.WriteString("\n</skill_instructions>\n</cloud_skill>\n")
	}
	b.WriteString("</cloud_skills>\n\n")
	b.WriteString(userText)
	return b.String()
}
