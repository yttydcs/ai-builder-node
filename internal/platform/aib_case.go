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
	"strings"
)

func runAIBCase(ctx context.Context, action string, args []string, in io.Reader, out io.Writer) error {
	f := flag.NewFlagSet("aib case "+action, flag.ContinueOnError)
	f.SetOutput(out)
	defaultFormat, formats := "compact", "compact or json output"
	if action == "protocols" || action == "merge-back" {
		defaultFormat, formats = "text", "text or json output"
	}
	format := f.String("format", defaultFormat, formats)
	var id, project, status, summary, commit, findings, file, strategy string
	var personal bool
	var after int64
	switch action {
	case "protocols":
	case "list":
		f.StringVar(&project, "project", "", "project ID")
		f.BoolVar(&personal, "personal", false, "personal scope")
		f.StringVar(&status, "status", "", "status")
	case "show", "events", "child", "merge-back":
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			id, args = args[0], args[1:]
		}
		if action == "events" {
			f.Int64Var(&after, "after-seq", 0, "exclusive event cursor")
		}
		if action == "child" {
			f.StringVar(&file, "file", "", "request JSON or -")
		}
		if action == "merge-back" {
			f.StringVar(&strategy, "strategy", "", "merge strategy: ff or merge")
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
		f.StringVar(&file, "file", "", "handoff plan JSON or -")
		f.String("title", "", "case title")
		f.String("objective", "", "acceptance objective")
		f.String("protocol", "", "published protocol ID")
		f.String("workspace", "", "workspace ID")
	default:
		return errors.New("unknown case subcommand; run aib --help")
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if action == "merge-back" && id == "" && f.NArg() == 1 {
		id = f.Arg(0)
	} else if f.NArg() != 0 {
		return errors.New("unexpected arguments or output format; use --help")
	}
	if *format != defaultFormat && *format != "json" {
		return errors.New("unexpected arguments or output format; use --help")
	}
	path, method := "", "GET"
	var body map[string]any
	switch action {
	case "protocols":
		path = "/protocols"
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
	case "show", "report", "events", "child", "merge-back":
		if action == "report" && id == "" {
			id = "current"
		}
		if !safeID.MatchString(id) || !strings.HasPrefix(id, "case_") && !(action == "report" && id == "current") {
			return errors.New("a case ID is required")
		}
		path = "/" + id
		switch action {
		case "merge-back":
			if strategy != "" && strategy != "ff" && strategy != "merge" {
				return errors.New("--strategy must be ff or merge")
			}
			method, path, body = "POST", path+"/merge-back", map[string]any{}
			if strategy != "" {
				body["strategy"] = strategy
			}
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
		method, path, body = "POST", "/handoff", map[string]any{}
		if file != "" {
			data, err := requestObject(file, in)
			if err != nil {
				return err
			}
			body = data
		}
		f.Visit(func(opt *flag.Flag) {
			switch opt.Name {
			case "title", "objective":
				body[opt.Name] = opt.Value.String()
			case "protocol", "workspace":
				body[opt.Name+"Id"] = opt.Value.String()
			}
		})
		for _, key := range []string{"title", "objective", "protocolId"} {
			if strings.TrimSpace(stringValue(body, key)) == "" {
				return fmt.Errorf("handoff requires a non-empty %s in --file or via flags", key)
			}
		}
		if _, ok := body["workspaceId"]; ok && !safeID.MatchString(stringValue(body, "workspaceId")) {
			return errors.New("invalid workspaceId")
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
	} else if action == "report" || action == "protocols" {
		return fmt.Errorf("%s requires a session token", action)
	} else if action == "handoff" {
		if id := os.Getenv("AIB_SESSION_ID"); id != "" {
			body["sessionId"] = id
		}
	}

	limit := aibResponseLimit
	if action == "show" {
		limit = 8 << 20
	}
	raw, response, err := client.requestWithLimit(ctx, method, base+path, body, limit)
	if err != nil {
		return err
	}
	if action == "protocols" && *format == "text" {
		return printCaseProtocols(out, raw)
	}
	if action == "merge-back" && *format == "text" {
		return printCaseMergeBack(out, raw)
	}
	if action == "handoff" && response.StatusCode == http.StatusAccepted {
		var proposal map[string]any
		if json.Unmarshal(raw, &proposal) != nil || proposal["mode"] != "proposal_pending" {
			return errors.New("unexpected handoff response: expected proposal_pending")
		}
		proposal["confirmationMessage"] = "Proposal card sent to the user in chat. Waiting for the user to click Confirm."
		raw, err = json.Marshal(proposal)
		if err != nil {
			return err
		}
	}
	return printAIB(out, raw, *format)
}

func printCaseProtocols(out io.Writer, raw json.RawMessage) error {
	var result struct {
		Protocols []struct {
			ID, Entry                                string
			Autonomy, Nodes                          json.RawMessage
			RequiresCode, SupportsPreplannedChildren bool
		}
	}
	if json.Unmarshal(raw, &result) != nil || result.Protocols == nil {
		return errors.New("expected a list of case protocols")
	}
	if len(result.Protocols) == 0 {
		_, err := fmt.Fprintln(out, "No case protocols available.")
		return err
	}
	for _, p := range result.Protocols {
		if p.ID == "" {
			return errors.New("case protocol missing ID")
		}
		if _, err := fmt.Fprintf(out, "%s  autonomy=%s  requiresCode=%t  supportsPreplannedChildren=%t  entry=%s  nodes=%s\n", p.ID, p.Autonomy, p.RequiresCode, p.SupportsPreplannedChildren, p.Entry, p.Nodes); err != nil {
			return err
		}
	}
	return nil
}

func printCaseMergeBack(out io.Writer, raw json.RawMessage) error {
	var res caseMergeBackResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return errors.New("unexpected case merge-back response")
	}
	if res.HeadCommit == "" && res.TargetBranch == "" && res.Strategy == "" {
		var wrapped struct {
			Result    *caseMergeBackResult `json:"result"`
			MergeBack *caseMergeBackResult `json:"mergeBack"`
		}
		if json.Unmarshal(raw, &wrapped) == nil {
			if wrapped.Result != nil {
				res = *wrapped.Result
			} else if wrapped.MergeBack != nil {
				res = *wrapped.MergeBack
			}
		}
	}
	var line strings.Builder
	fmt.Fprintf(&line, "merged=%t  alreadyMerged=%t  targetBranch=%s  headCommit=%s  strategy=%s",
		res.Merged, res.AlreadyMerged, aibTerminalText(res.TargetBranch), aibTerminalText(res.HeadCommit), aibTerminalText(res.Strategy))
	if res.Branch != "" {
		fmt.Fprintf(&line, "  branch=%s", aibTerminalText(res.Branch))
	}
	line.WriteByte('\n')
	_, err := io.WriteString(out, line.String())
	return err
}
