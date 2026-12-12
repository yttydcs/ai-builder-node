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
	var id, project, status, summary, commit, findings, title, objective, protocol, workspace, file string
	var personal bool
	var after int64
	switch action {
	case "list":
		f.StringVar(&project, "project", "", "project ID")
		f.BoolVar(&personal, "personal", false, "personal scope")
		f.StringVar(&status, "status", "", "status")
	case "show", "events", "child":
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			id, args = args[0], args[1:]
		}
		if action == "events" {
			f.Int64Var(&after, "after-seq", 0, "exclusive event cursor")
		}
		if action == "child" {
			f.StringVar(&file, "file", "", "request JSON or -")
		}
	case "delegate":
		f.StringVar(&project, "project", "", "project ID")
		f.StringVar(&file, "file", "", "request JSON or -")
	case "report":
		f.StringVar(&id, "case", os.Getenv("AIB_CASE_ID"), "case ID")
		f.StringVar(&summary, "summary", "", "claim summary")
		f.StringVar(&commit, "commit", "", "candidate commit")
		f.StringVar(&findings, "findings-file", "", "JSON findings array")
	case "handoff":
		f.StringVar(&title, "title", "", "case title")
		f.StringVar(&objective, "objective", "", "acceptance objective")
		f.StringVar(&protocol, "protocol", "", "published protocol ID")
		f.StringVar(&workspace, "workspace", "", "workspace ID")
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
			q.Set("scopeId", project)
		}
		if status != "" {
			q.Set("status", status)
		}
		if len(q) != 0 {
			path += "?" + q.Encode()
		}
	case "show", "report", "events", "child":
		if action == "report" && id == "" {
			id = "current"
		}
		if !safeID.MatchString(id) || !strings.HasPrefix(id, "case_") && !(action == "report" && id == "current") {
			return errors.New("a case ID is required")
		}
		path = "/" + id
		switch action {
		case "events":
			if after < 0 || after > 1<<53-1 {
				return errors.New("invalid --after-seq")
			}
			path += fmt.Sprintf("/events?afterSeq=%d", after)
		case "child":
			data, err := requestObject(file, in)
			if err != nil {
				return err
			}
			method, path, body = "POST", path+"/children", data
		case "report":
			if strings.TrimSpace(summary) == "" || commit != "" && !caseCommit(commit) {
				return errors.New("provide --summary and optionally a full --commit SHA")
			}
			method, path, body = "POST", path+"/report", map[string]any{"summary": summary}
			if commit != "" {
				body["candidateCommit"] = commit
			}
			if findings != "" {
				data, err := aibScriptFile(findings, in)
				if err != nil {
					return err
				}
				var items []struct {
					Path    string
					Line    *int
					Message string
				}
				dec := json.NewDecoder(strings.NewReader(string(data)))
				dec.DisallowUnknownFields()
				if !json.Valid(data) || dec.Decode(&items) != nil || items == nil {
					return errors.New("invalid findings array")
				}
				for _, v := range items {
					if v.Path == "" || v.Message == "" || v.Line != nil && *v.Line < 1 {
						return errors.New("invalid finding")
					}
				}
				body["findings"] = json.RawMessage(data)
			}
		}
	case "delegate":
		if !safeID.MatchString(project) {
			return errors.New("--project is required")
		}
		data, err := requestObject(file, in)
		if err != nil {
			return err
		}
		if p, ok := data["projectId"]; ok && p != project {
			return errors.New("conflicting projectId")
		}
		method, body = "POST", data
		body["projectId"] = project
	case "handoff":
		if strings.TrimSpace(title) == "" || strings.TrimSpace(objective) == "" || strings.TrimSpace(protocol) == "" || workspace != "" && !safeID.MatchString(workspace) {
			return errors.New("provide --title, --objective, --protocol and optionally --workspace ID")
		}
		method, path, body = "POST", "/handoff", map[string]any{"title": title, "objective": objective, "protocolId": protocol}
		if workspace != "" {
			body["workspaceId"] = workspace
		}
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
	if action == "delegate" {
		base = "/my/case-delegations"
	}
	if strings.HasPrefix(credentials.Token, "asess_") {
		base = "/runtime" + base
	} else if action == "report" {
		return errors.New("report requires a session token")
	} else if action == "handoff" {
		if id := os.Getenv("AIB_SESSION_ID"); id != "" {
			body["sessionId"] = id
		}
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
