package platform

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const workspaceGuidance = "Default to editing and committing only in the current workspace. You may read the origin for context or inspect uncommitted changes there. Operate on the origin when merging back or when the user explicitly authorizes it."

func (r *Runtime) configureWorkspaceProfile(profile *HarnessConfig, c Command, cwd string) (string, error) {
	raw, ok := c.Payload["workspace"]
	if !ok {
		return "", nil
	}
	var w workspaceDisk
	if err := decodeGitValue(raw, &w); err != nil || !workspaceIDPattern.MatchString(w.ID) || (w.Kind != "main" && w.Kind != "branch") {
		return "", errors.New("session workspace identity or working directory does not match")
	}
	resolved, err := AllowedDirectory(r.cfg.Roots, w.Path)
	if err != nil || !sameDirectory(resolved, cwd) {
		return "", errors.New("session workspace directory does not match")
	}
	if w.Kind == "branch" && (!workspaceIDPattern.MatchString(w.ParentWorkspaceID) || !filepath.IsAbs(w.OriginPath) || w.BranchName == "") {
		return "", errors.New("branch workspace is missing lineage")
	}
	if r.store == nil || !safeID.MatchString(c.SessionID) {
		return "", errors.New("cannot place session workspace metadata in Node state")
	}
	var meta map[string]any
	if err := decodeGitValue(raw, &meta); err != nil {
		return "", err
	}
	meta["path"], meta["guidance"] = cwd, workspaceGuidance
	dir := r.store.path + ".workspaces"
	if err := syncCheckPath(dir); err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	file := filepath.Join(dir, c.SessionID+".json")
	if err := syncCheckPath(file); err != nil {
		return "", err
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(file); err == nil {
		if err := os.Chmod(file, 0600); err != nil {
			return "", err
		}
	}
	if err := syncAtomic(file, data); err != nil {
		return "", err
	}
	if err := os.Chmod(file, 0400); err != nil {
		return "", err
	}
	if profile.runtimeEnv == nil {
		profile.runtimeEnv = map[string]string{}
	}
	for key, value := range map[string]string{
		"AIB_WORKSPACE_ID": w.ID, "AIB_WORKSPACE_PATH": cwd, "AIB_WORKSPACE_KIND": w.Kind,
		"AIB_WORKSPACE_NAME": w.Name, "AIB_WORKSPACE_BRANCH": w.BranchName,
		"AIB_WORKSPACE_ORIGIN_WORKSPACE_ID": w.ParentWorkspaceID, "AIB_WORKSPACE_ORIGIN_PATH": w.OriginPath,
		"AIB_WORKSPACE_META_FILE": file,
	} {
		profile.runtimeEnv[key] = value
	}
	lineage := fmt.Sprintf("AI Builder workspace %q (%s), path %q.", w.Name, w.Kind, cwd)
	if w.Kind == "branch" {
		lineage += fmt.Sprintf(" Branch %q was forked from workspace %q at %q. Baseline %q.", w.BranchName, w.ParentWorkspaceID, w.OriginPath, w.BaseRef)
	}
	return lineage + " " + workspaceGuidance + " Run aib workspace info for the live workspace details and active collaborators.", nil
}

func aibWorkspaceMetadata(ctx context.Context) (json.RawMessage, error) {
	creds, err := loadAIBCredentials()
	if err == nil {
		var client *aibClient
		client, err = newAIBClient(creds)
		if err == nil {
			online, cancel := context.WithTimeout(ctx, 3*time.Second)
			var response *http.Response
			var raw json.RawMessage
			raw, response, err = client.request(online, http.MethodGet, "/runtime/workspace", nil)
			cancel()
			if err == nil {
				return raw, nil
			}
			var httpErr *aibHTTPError
			if (errors.As(err, &httpErr) && httpErr.status < 500) || response != nil {
				return nil, err
			}
		}
	}
	file := os.Getenv("AIB_WORKSPACE_META_FILE")
	if file == "" {
		if err != nil {
			return nil, err
		}
		return nil, errors.New("no workspace metadata is available")
	}
	data, _, err := readWorkspaceFile(file)
	if err != nil {
		return nil, err
	}
	if !json.Valid(data) || len(data) > 1<<20 {
		return nil, errors.New("invalid local workspace metadata")
	}
	return json.Marshal(map[string]json.RawMessage{"workspace": data})
}

func decodeAIBWorkspace(raw []byte) (workspaceDisk, error) {
	var response struct {
		Workspace workspaceDisk `json:"workspace"`
	}
	err := json.Unmarshal(raw, &response)
	w := response.Workspace
	if err != nil || !workspaceIDPattern.MatchString(w.ID) || !filepath.IsAbs(w.Path) || w.Kind != "main" && w.Kind != "branch" {
		return w, errors.New("invalid workspace metadata")
	}
	return w, nil
}

func runAIBWorkspace(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("use aib workspace info, diff or fork")
	}
	action, args := args[0], args[1:]
	flags := flag.NewFlagSet("aib workspace "+action, flag.ContinueOnError)
	flags.SetOutput(out)
	format := flags.String("format", "compact", "compact or json")
	name, branch := "", ""
	if action == "fork" {
		flags.StringVar(&name, "name", "", "new workspace name")
		flags.StringVar(&branch, "branch", "", "branch name")
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *format != "compact" && *format != "json" {
		return errors.New("invalid workspace flags")
	}
	switch action {
	case "info", "fork":
		var raw json.RawMessage
		var err error
		if action == "info" {
			raw, err = aibWorkspaceMetadata(ctx)
		} else {
			if strings.TrimSpace(name) == "" {
				return errors.New("workspace fork requires --name")
			}
			creds, ok := injectedAIBCredentials()
			if !ok {
				return errors.New("workspace fork requires an active AI Builder session")
			}
			client, err := newAIBClient(creds)
			if err != nil {
				return err
			}
			raw, _, err = client.request(ctx, http.MethodPost, "/runtime/workspace/fork", map[string]string{"name": name, "branchName": branch})
			if err != nil {
				return err
			}
		}
		if err != nil {
			return err
		}
		w, err := decodeAIBWorkspace(raw)
		if err != nil {
			return err
		}
		if *format == "json" {
			return printAIB(out, raw, *format)
		}
		var view struct {
			Workspace struct {
				ActiveSessions []struct{ SessionID, Title, Status string } `json:"activeSessions"`
			} `json:"workspace"`
		}
		if err := json.Unmarshal(raw, &view); err != nil {
			return err
		}
		var text strings.Builder
		fmt.Fprintf(&text, "%s (%s) %s\n%s\n", w.Name, w.Kind, w.ID, w.Path)
		if w.OriginPath != "" {
			fmt.Fprintf(&text, "Origin: %s (%s)\nBranch: %s\nBaseline: %s\n", w.OriginPath, w.ParentWorkspaceID, w.BranchName, w.BaseRef)
		}
		for _, repo := range w.Repos {
			fmt.Fprintf(&text, "%s  %s\n", repo.RelPath, repo.Branch)
		}
		for _, session := range view.Workspace.ActiveSessions {
			fmt.Fprintf(&text, "%s  %s  %s\n", session.SessionID, session.Status, session.Title)
		}
		_, err = io.WriteString(out, text.String())
		return err
	case "diff":
		raw, err := aibWorkspaceMetadata(ctx)
		if err != nil {
			return err
		}
		w, err := decodeAIBWorkspace(raw)
		if err != nil {
			return err
		}
		if err := syncCheckPath(w.Path); err != nil {
			return err
		}
		diff, err := diffWorkspace(ctx, w)
		if err != nil {
			return err
		}
		if *format == "json" {
			return json.NewEncoder(out).Encode(diff)
		}
		var text strings.Builder
		fmt.Fprintf(&text, "%s  clean=%t\n", w.Path, diff.Clean)
		for _, repo := range diff.Repos {
			fmt.Fprintf(&text, "%s  %s  ahead=%d behind=%d dirty=%t\n", repo.RelPath, repo.Branch, repo.Ahead, repo.Behind, repo.Dirty)
			if repo.Stat != "" {
				fmt.Fprintln(&text, repo.Stat)
			}
			if repo.Diff != "" {
				fmt.Fprint(&text, repo.Diff)
			}
		}
		for _, file := range diff.NonGitChanges {
			fmt.Fprintf(&text, "%s  %s\n", file.Status, file.RelPath)
		}
		_, err = io.WriteString(out, text.String())
		return err
	default:
		return errors.New("use aib workspace info, diff or fork")
	}
}

func runAIBGitCredential(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) != 1 {
		return errors.New("use aib git-credential get|store|erase")
	}
	switch args[0] {
	case "store", "erase":
		return discardGitCredential(in)
	case "capability":
		return nil
	case "get":
	default:
		return errors.New("use aib git-credential get|store|erase")
	}
	fields := map[string]string{}
	scanner := bufio.NewScanner(io.LimitReader(in, 64<<10))
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			break
		}
		k, v, ok := strings.Cut(line, "=")
		if ok {
			fields[strings.TrimSpace(k)] = v
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	proto := strings.ToLower(strings.TrimSpace(fields["protocol"]))
	host := strings.TrimSpace(fields["host"])
	if host == "" || (proto != "" && proto != "https" && proto != "http") {
		return nil
	}
	creds, err := loadAIBCredentials()
	if err != nil {
		return nil
	}
	client, err := newAIBClient(creds)
	if err != nil {
		return nil
	}
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	body := map[string]any{
		"protocol":  proto,
		"host":      host,
		"path":      fields["path"],
		"operation": "fetch",
	}
	if branch := strings.TrimSpace(os.Getenv("AIB_WORKSPACE_BRANCH")); branch != "" {
		body["branch"] = branch
	}
	raw, _, err := client.request(reqCtx, http.MethodPost, "/runtime/git-credential", body)
	if err != nil {
		// Unconfigured hosts return 404; let Git fall through to any other configured helper.
		if strings.Contains(err.Error(), "NOT_FOUND") || strings.Contains(err.Error(), "404") {
			return nil
		}
		return err
	}
	var resp struct {
		Username string `json:"username"`
		Secret   string `json:"secret"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil || resp.Secret == "" {
		return nil
	}
	if resp.Username != "" {
		if _, err := fmt.Fprintf(out, "username=%s\n", resp.Username); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(out, "password=%s\n", resp.Secret)
	return err
}
