package platform

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	BuildVersion = "dev"
	BuildChannel = "dev"
	BuildCommit  string
	BuildTime    string
	// ReleasePublicKeyHex may be injected via -ldflags at build time to enforce
	// offline Ed25519 signature verification on every OTA self_update binary.
	ReleasePublicKeyHex string
)

const maxNodeUpdateSize = 128 << 20

var nodeUpdateVersionPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func detectSelfUpdateMode(override string, container bool) string {
	if override == "disabled" {
		return "disabled"
	}
	if override == "container" || container {
		return "container"
	}
	return "binary"
}

func localSelfUpdateMode() string {
	_, err := os.Stat("/.dockerenv")
	return detectSelfUpdateMode(os.Getenv("AI_BUILDER_SELF_UPDATE"), err == nil || os.Getenv("KUBERNETES_SERVICE_HOST") != "")
}

type selfUpdatePayload struct {
	version   string
	platform  string
	checksum  string
	signature string
	size      int64
	guardIdle bool
}

func parseSelfUpdate(payload map[string]any) (selfUpdatePayload, error) {
	if err := payloadKeys(payload, "version", "os", "arch", "sha256", "size", "requireIdle", "force", "signature"); err != nil {
		return selfUpdatePayload{}, err
	}
	version, checksum := stringValue(payload, "version"), stringValue(payload, "sha256")
	signature := strings.ToLower(strings.TrimSpace(stringValue(payload, "signature")))
	if signature != "" {
		if len(signature) != ed25519.SignatureSize*2 {
			return selfUpdatePayload{}, errors.New("invalid self_update Ed25519 signature format")
		}
		if _, err := hex.DecodeString(signature); err != nil {
			return selfUpdatePayload{}, errors.New("invalid self_update Ed25519 signature hex")
		}
	}
	size, sizeOK := payload["size"].(float64)
	requireIdle, idleOK := payload["requireIdle"].(bool)
	force, forceOK := payload["force"].(bool)
	if !validUpdateVersion(version) || !validFingerprint(strings.ToLower(checksum)) ||
		!sizeOK || size <= 0 || size > maxNodeUpdateSize || size != float64(int64(size)) || !idleOK || !forceOK {
		return selfUpdatePayload{}, errors.New("invalid self_update version, SHA-256, size or idle flags")
	}
	osName, arch := stringValue(payload, "os"), stringValue(payload, "arch")
	if osName != runtime.GOOS || arch != runtime.GOARCH {
		return selfUpdatePayload{}, errors.New("self_update binary platform does not match this Node")
	}
	return selfUpdatePayload{version: version, platform: osName + "/" + arch, checksum: strings.ToLower(checksum),
		signature: signature, size: int64(size), guardIdle: requireIdle && !force}, nil
}

func canonicalOTASignMessage(version, platform, checksum string, size int64) []byte {
	return []byte("ai-builder-node-ota-v1\n" + version + "\n" + platform + "\n" + strings.ToLower(checksum) + "\n" + strconv.FormatInt(size, 10) + "\n")
}

func configuredOTAPublicKeyHex() string {
	// Compile-time ReleasePublicKeyHex takes priority so an environment variable
	// cannot silently replace a release key baked into an official binary.
	if pubHex := strings.ToLower(strings.TrimSpace(ReleasePublicKeyHex)); pubHex != "" {
		return pubHex
	}
	return strings.ToLower(strings.TrimSpace(os.Getenv("AI_BUILDER_OTA_PUBLIC_KEY")))
}

func resolveOTAPublicKey() (ed25519.PublicKey, bool, error) {
	pubHex := configuredOTAPublicKeyHex()
	if pubHex == "" {
		return nil, false, nil
	}
	pubBytes, err := hex.DecodeString(pubHex)
	if err != nil || len(pubBytes) != ed25519.PublicKeySize {
		return nil, true, errors.New("invalid Ed25519 release public key")
	}
	return ed25519.PublicKey(pubBytes), true, nil
}

func signedSelfUpdateEnabled() bool {
	_, configured, err := resolveOTAPublicKey()
	return configured && err == nil
}

func verifyNodeUpdateSignature(update selfUpdatePayload) error {
	pubKey, configured, err := resolveOTAPublicKey()
	if err != nil {
		return err
	}
	requireSigned := strings.EqualFold(strings.TrimSpace(os.Getenv("AI_BUILDER_REQUIRE_SIGNED_OTA")), "true") || configured
	if !requireSigned {
		return nil
	}
	if !configured {
		return errors.New("OTA signature verification is required, but no Ed25519 release public key is configured")
	}
	if update.signature == "" {
		return errors.New("refusing unsigned Node OTA update: missing Ed25519 signature")
	}
	sigBytes, err := hex.DecodeString(update.signature)
	if err != nil || len(sigBytes) != ed25519.SignatureSize {
		return errors.New("invalid Node OTA Ed25519 signature")
	}
	msg := canonicalOTASignMessage(update.version, update.platform, update.checksum, update.size)
	if !ed25519.Verify(pubKey, msg, sigBytes) {
		return errors.New("Node OTA Ed25519 signature verification failed")
	}
	return nil
}

func validUpdateVersion(version string) bool {
	return nodeUpdateVersionPattern.MatchString(version) && !strings.HasSuffix(version, ".")
}

func (c *Client) downloadNodeUpdate(ctx context.Context, update selfUpdatePayload, file *os.File) error {
	// Verify Ed25519 signature before making any HTTP request or writing to disk.
	if err := verifyNodeUpdateSignature(update); err != nil {
		return err
	}
	id, token := c.store.Credentials()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/machines/"+id+"/node-releases/"+update.version+"/binary/"+update.platform, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := *c.http
	client.Timeout = 5 * time.Minute
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("download Node update: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Controller rejected Node update download (HTTP %d)", resp.StatusCode)
	}
	if resp.ContentLength >= 0 && resp.ContentLength != update.size {
		return errors.New("Node update download content length does not match")
	}
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(file, hash), io.LimitReader(resp.Body, update.size+1))
	if err != nil {
		return fmt.Errorf("read Node update binary: %w", err)
	}
	if size != update.size {
		return errors.New("Node update download size does not match")
	}
	if hex.EncodeToString(hash.Sum(nil)) != update.checksum {
		return errors.New("Node update download SHA-256 does not match")
	}
	return file.Sync()
}

func (r *Runtime) runSelfUpdate(c Command) {
	if r.updateMode != "binary" {
		r.completeSelfUpdate(c, "", errors.New("self-update is disabled or running inside a container"))
		return
	}
	update, err := parseSelfUpdate(c.Payload)
	if err != nil {
		r.completeSelfUpdate(c, "", err)
		return
	}
	exe, err := os.Executable()
	if err == nil {
		exe, err = evalNodeSymlinks(exe)
	}
	if err == nil {
		err = r.installNodeUpdate(r.ctx, exe, update)
	}
	r.completeSelfUpdate(c, update.version, err)
}

func (r *Runtime) completeSelfUpdate(c Command, version string, updateErr error) {
	result := map[string]any{"ok": updateErr == nil}
	if updateErr != nil {
		result["error"] = shortText(updateErr.Error(), 2048)
	} else {
		result["restarting"], result["version"] = true, version
	}
	if err := r.store.Complete(c, result); err != nil {
		r.fail(err)
		return
	}
	if updateErr != nil {
		return
	}
	// Keep the current process alive until Controller acknowledges the durable result.
	path := "/machines/" + c.MachineID + "/commands/" + c.ID + "/result"
	for r.store.hasPendingDelivery(path) {
		if !wait(r.ctx, 50*time.Millisecond) {
			return
		}
	}
	if wait(r.ctx, 500*time.Millisecond) {
		r.stopForUpdate()
	}
}

func (r *Runtime) nodeUpdateBusy() bool {
	if len(r.scriptRuns) != 0 {
		return true
	}
	for _, session := range r.sessions {
		if !session.closed && (!session.ready || session.busy) {
			return true
		}
	}
	return false
}

func (r *Runtime) installNodeUpdate(ctx context.Context, exe string, update selfUpdatePayload) error {
	if err := verifyNodeUpdateSignature(update); err != nil {
		return err
	}
	r.mu.Lock()
	busy := r.updating || update.guardIdle && r.nodeUpdateBusy()
	r.mu.Unlock()
	if busy {
		return errors.New("busy: Node update or active work is in progress")
	}
	lease, err := lockState(exe + ".update.lock")
	if err != nil {
		return fmt.Errorf("lock Node executable for update: %w", err)
	}
	defer lease.Close()
	tmp := exe + ".update.tmp"
	if err := removeNodeUpdateFile(tmp); err != nil {
		return err
	}
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	err = errors.Join(r.client.downloadNodeUpdate(ctx, update, file), file.Close())
	if err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(tmp, 0755); err != nil {
			return err
		}
	}
	if err := checkNodeUpdateVersion(ctx, tmp, update.version); err != nil {
		return err
	}

	r.mu.Lock()
	if r.updating || update.guardIdle && r.nodeUpdateBusy() {
		r.mu.Unlock()
		return errors.New("busy: Node update or active work is in progress")
	}
	r.updating = true
	r.mu.Unlock()
	if err := replaceNodeExecutable(exe, tmp); err != nil {
		r.mu.Lock()
		r.updating = false
		r.mu.Unlock()
		return err
	}
	return nil
}

func nodeSelfTestEnv() []string {
	env := []string{}
	for _, entry := range os.Environ() {
		key, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		switch strings.ToUpper(key) {
		case "PATH", "HOME", "USERPROFILE", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "TMPDIR", "AIB_TEST_FAIL_VERSION":
			env = append(env, entry)
		}
	}
	return env
}

func checkNodeUpdateVersion(ctx context.Context, binary, version string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "--version")
	cmd.Env = nodeSelfTestEnv()
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("Node update --version self-test failed: %w", err)
	}
	if !slices.Contains(strings.Fields(string(out)), version) {
		return fmt.Errorf("Node update --version self-test did not report %s", version)
	}
	return nil
}

func removeNodeUpdateFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// CleanNodeUpdateBackup runs only when the Node service starts.
func CleanNodeUpdateBackup() error {
	if runtime.GOOS != "windows" {
		return nil
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	exe, err = evalNodeSymlinks(exe)
	if err != nil {
		return err
	}
	return removeNodeUpdateFile(exe + ".old")
}

func replaceNodeExecutable(exe, tmp string) error {
	if runtime.GOOS == "windows" {
		backup := exe + ".old"
		if err := removeNodeUpdateFile(backup); err != nil {
			return err
		}
		if err := os.Rename(exe, backup); err != nil {
			return fmt.Errorf("back up running Node executable: %w", err)
		}
		if err := os.Rename(tmp, exe); err != nil {
			return errors.Join(fmt.Errorf("install Node executable: %w", err), os.Rename(backup, exe))
		}
		return nil
	}
	backup := tmp + ".bak"
	if err := removeNodeUpdateFile(backup); err != nil {
		return err
	}
	if err := os.Link(exe, backup); err != nil {
		return fmt.Errorf("back up running Node executable: %w", err)
	}
	defer os.Remove(backup)
	if err := os.Rename(backup, exe+".bak"); err != nil {
		return fmt.Errorf("save Node executable backup: %w", err)
	}
	return os.Rename(tmp, exe)
}
