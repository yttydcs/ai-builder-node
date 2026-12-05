package platform

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

func runAIBSkill(ctx context.Context, action string, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("aib skill "+action, flag.ContinueOnError)
	flags.SetOutput(out)
	format := flags.String("format", "compact", "compact or json output")
	var selector, dest string
	switch action {
	case "list":
	case "pull":
		flags.StringVar(&dest, "dest", "", "new directory to extract into (default: Node private storage)")
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			selector, args = args[0], args[1:]
		}
	default:
		return errors.New("unknown skill subcommand; run aib skill --help")
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || action == "pull" && (!safeID.MatchString(selector) || selector == "." || selector == "..") {
		return errors.New("usage: aib skill list | aib skill pull <slug-or-id> [--dest <dir>]")
	}
	if *format != "compact" && *format != "json" {
		return errors.New("--format must be compact or json")
	}
	credentials, err := loadAIBCredentials()
	if err != nil {
		return err
	}
	if !strings.HasPrefix(credentials.Token, "asess_") {
		return errors.New("aib skill requires an AI Builder session runtime credential")
	}
	client, err := newAIBClient(credentials)
	if err != nil {
		return err
	}
	if action == "list" {
		raw, _, err := client.request(ctx, http.MethodGet, "/runtime/skills", nil)
		if err != nil {
			return err
		}
		return printAIB(out, raw, *format)
	}

	resp, err := client.open(ctx, http.MethodGet, "/runtime/skills/"+url.PathEscape(selector)+"/archive", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	archive, err := readCloudSkillArchive(resp, resp.ContentLength, resp.Header.Get("X-Cloud-Skill-Hash"))
	if err != nil {
		return err
	}
	dir, files, err := unpackPulledSkill(archive, dest)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	if *format == "json" {
		encoder.SetIndent("", "  ")
	}
	return encoder.Encode(struct {
		Path  string               `json:"path"`
		Files []CloudSkillFileMeta `json:"files"`
	}{dir, files})
}

func unpackPulledSkill(archive []byte, dest string) (string, []CloudSkillFileMeta, error) {
	var dir string
	if dest == "" {
		base := os.Getenv("AIB_SKILL_CACHE_DIR")
		if base == "" {
			return "", nil, errors.New("Node private Skill storage is unavailable; specify --dest")
		}
		base = filepath.Join(base, "pulls")
		if err := syncCheckPath(base); err != nil {
			return "", nil, err
		}
		if err := os.MkdirAll(base, 0700); err != nil {
			return "", nil, err
		}
		var err error
		dir, err = makePrivateSkillTempDir(base, "skill-")
		if err != nil {
			return "", nil, err
		}
	} else {
		var err error
		dir, err = filepath.Abs(dest)
		if err != nil {
			return "", nil, err
		}
		if runtime.GOOS == "windows" {
			volume := filepath.VolumeName(dir)
			rel := strings.TrimLeft(strings.TrimPrefix(dir, volume), "\\\\/")
			if len(volume) != 2 || !filepath.IsLocal(rel) {
				return "", nil, errors.New("--dest must be a local filesystem directory")
			}
			for _, segment := range strings.Split(filepath.ToSlash(rel), "/") {
				if strings.HasSuffix(segment, ".") || strings.TrimSpace(segment) != segment {
					return "", nil, errors.New("--dest contains an unsafe Windows path component")
				}
			}
		}
		if err := syncCheckPath(dir); err != nil {
			return "", nil, err
		}
		if err := os.Mkdir(dir, 0700); err != nil {
			return "", nil, fmt.Errorf("--dest must name a new directory with an existing parent: %w", err)
		}
		if err := protectPrivateDirectory(dir); err != nil {
			return "", nil, errors.Join(err, os.Remove(dir))
		}
	}
	files, err := extractCloudSkillArchiveToDir(archive, dir)
	if err != nil {
		return "", nil, errors.Join(err, os.RemoveAll(dir))
	}
	return dir, files, nil
}
