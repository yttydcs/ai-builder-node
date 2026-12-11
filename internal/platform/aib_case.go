package platform

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
)

func runAIBCase(ctx context.Context, action string, args []string, in io.Reader, out io.Writer) error {
	f := flag.NewFlagSet("aib case "+action, flag.ContinueOnError)
	f.SetOutput(out)
	format := f.String("format", "compact", "compact or json output")
	var id, project, status, outcome, summary, branch, commit, evidence, findings, title, objective, protocol, gate string
	var personal bool
	var modified aibStringList
	switch action {
	case "list":
		f.StringVar(&project, "project", "", "project ID")
		f.BoolVar(&personal, "personal", false, "use personal scope")
		f.StringVar(&status, "status", "", "case status")
	case "show":
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			id, args = args[0], args[1:]
		}
	case "report":
		f.StringVar(&id, "case", os.Getenv("AIB_CASE_ID"), "case ID (defaults to the current case)")
		f.StringVar(&outcome, "outcome", "", "structured outcome")
		f.StringVar(&summary, "summary", "", "result summary")
		f.StringVar(&branch, "branch", "", "candidate branch")
		f.StringVar(&commit, "commit", "", "candidate commit")
		f.Var(&modified, "modified-file", "changed path relative to the repository (repeatable)")
		f.StringVar(&evidence, "evidence-file", "", "JSON evidence object")
		f.StringVar(&findings, "findings-file", "", "JSON findings array")
	case "handoff":
		f.StringVar(&title, "title", "", "case title")
		f.StringVar(&objective, "objective", "", "acceptance objective")
		f.StringVar(&protocol, "protocol", "software-change/v1", "software-change/v1 or incident-recovery/v1")
		f.StringVar(&gate, "gate-command", "", "verification command")
	default:
		return errors.New("unknown case subcommand; run aib --help")
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || *format != "compact" && *format != "json" {
		return errors.New("unexpected arguments or output format; use --help")
	}
	path, method := "", "GET"
	var body map[string]any
	switch action {
	case "list":
		if personal && project != "" || project != "" && !safeID.MatchString(project) {
			return errors.New("use --project ID or --personal")
		}
		q := url.Values{}
		if personal {
			q.Set("scope", "personal")
		} else if project != "" {
			q.Set("scope", "project")
			q.Set("projectId", project)
		}
		if status != "" {
			q.Set("status", status)
		}
		if len(q) != 0 {
			path += "?" + q.Encode()
		}
	case "show", "report":
		if action == "report" && id == "" {
			id = "current"
		}
		if !safeID.MatchString(id) || !strings.HasPrefix(id, "case_") && !(action == "report" && id == "current") {
			return errors.New("a case ID is required")
		}
		path += "/" + id
		if action == "report" {
			if strings.TrimSpace(outcome) == "" || strings.TrimSpace(summary) == "" {
				return errors.New("--outcome and --summary are required")
			}
			method, path = "POST", path+"/report"
			body = map[string]any{"outcome": outcome, "summary": summary, "candidateBranch": branch, "candidateCommit": commit}
			if len(modified) != 0 {
				body["modifiedFiles"] = modified
			}
			for _, file := range []struct {
				path, field string
				shape       byte
			}{{evidence, "evidence", '{'}, {findings, "findings", '['}} {
				if file.path == "" {
					continue
				}
				data, err := aibScriptFile(file.path, in)
				if err != nil {
					return err
				}
				trimmed := strings.TrimSpace(string(data))
				if !json.Valid(data) || trimmed[0] != file.shape {
					return fmt.Errorf("invalid JSON %s file", file.field)
				}
				body[file.field] = json.RawMessage(data)
			}
		}
	case "handoff":
		if strings.TrimSpace(title) == "" || protocol != "software-change/v1" && protocol != "incident-recovery/v1" {
			return errors.New("--title and a supported --protocol are required")
		}
		method, path = "POST", path+"/handoff"
		body = map[string]any{"sessionId": os.Getenv("AIB_SESSION_ID"), "title": title, "objective": objective,
			"protocol": protocol, "gateCommand": gate}
	}
	credentials, err := loadAIBCredentials()
	if err != nil {
		return err
	}
	client, err := newAIBClient(credentials)
	if err != nil {
		return err
	}
	base := "/cases"
	if strings.HasPrefix(credentials.Token, "asess_") || action == "report" {
		base = "/runtime/cases"
	}
	limit := aibResponseLimit
	if action == "show" {
		limit = 8 << 20
	}
	raw, _, err := client.requestWithLimit(ctx, method, base+path, body, limit)
	if err != nil {
		return err
	}
	return printAIB(out, raw, *format)
}
