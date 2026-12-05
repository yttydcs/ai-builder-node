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
	"strconv"
	"strings"
	"time"
)

func aibScriptID(id, prefix string) bool {
	return len(id) > len(prefix) && strings.HasPrefix(id, prefix) && safeID.MatchString(id)
}

func runAIBScript(ctx context.Context, action string, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("aib script "+action, flag.ContinueOnError)
	fs.SetOutput(out)
	format := fs.String("format", "compact", "compact or json output")
	var id, project, name, description, kind, mode, codePath, envPath, branch, machine, policy, cronExpr, zone, inputPath, failureSource string
	var personal, waitRun, follow, cronEnabled bool
	var parallel, timeout, after int
	var version int64
	var milestones, milestonesPath, step, stepLabel, stepStatus, detail string
	var percent int
	switch action {
	case "list", "save":
		fs.StringVar(&project, "project", "", "project ID (defaults to AIB_PROJECT_ID on creation)")
		fs.BoolVar(&personal, "personal", false, "use personal scripts")
	case "progress":
		fs.StringVar(&id, "run", os.Getenv("AIB_SCRIPT_RUN_ID"), "script run ID (defaults to AIB_SCRIPT_RUN_ID)")
	default:
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			id, args = args[0], args[1:]
		}
	}
	switch action {
	case "list", "show", "status", "cancel":
	case "save":
		fs.StringVar(&id, "id", "", "script ID to update")
		fs.Int64Var(&version, "expected-version", 0, "current script version")
		fs.StringVar(&name, "name", "", "script name")
		fs.StringVar(&description, "description", "", "script description")
		fs.StringVar(&kind, "runtime", "", "python, node or shell")
		fs.StringVar(&mode, "exec-mode", "inline", "inline or repo")
		fs.StringVar(&codePath, "code-file", "", "source file or - for stdin")
		fs.StringVar(&envPath, "env-file", "", "JSON environment array from a private file or - for stdin")
		fs.StringVar(&milestones, "milestones", "", "JSON milestone array")
		fs.StringVar(&milestonesPath, "milestones-file", "", "JSON milestone array from a file or - for stdin")
		fs.StringVar(&branch, "branch", "", "repo branch")
		fs.StringVar(&machine, "machine", "", "target machine ID")
		fs.StringVar(&policy, "concurrency", "queue", "queue, parallel or cancel_previous")
		fs.IntVar(&parallel, "max-parallel", 4, "parallel run limit")
		fs.IntVar(&timeout, "timeout", 300, "execution timeout in seconds")
		fs.StringVar(&cronExpr, "cron", "", "five-field cron expression")
		fs.StringVar(&zone, "cron-tz", "Asia/Shanghai", "IANA time zone")
		fs.BoolVar(&cronEnabled, "cron-enabled", false, "enable time-based triggering")
		fs.StringVar(&failureSource, "on-failure-source", "", "event source ID for failure handling")
	case "run":
		fs.StringVar(&inputPath, "input-file", "", "JSON event input file or - for stdin")
		fs.StringVar(&branch, "branch", "", "repo branch override")
		fs.StringVar(&machine, "machine", "", "target machine override")
		fs.BoolVar(&waitRun, "wait", false, "wait for a terminal run")
	case "progress":
		fs.StringVar(&step, "step", "", "milestone ID")
		fs.StringVar(&stepLabel, "label", "", "milestone label")
		fs.StringVar(&stepStatus, "status", "", "pending, running, done, failed or skipped")
		fs.IntVar(&percent, "percent", 0, "progress percentage between 0 and 100")
		fs.StringVar(&detail, "detail", "", "short progress detail")
		fs.StringVar(&milestones, "milestones", "", "JSON milestone array")
	case "logs":
		fs.BoolVar(&follow, "follow", false, "follow new output until the run finishes")
		fs.IntVar(&after, "after-seq", 0, "start after the specified log sequence")
	default:
		return errors.New("unknown script subcommand; run aib script --help")
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 || (*format != "compact" && *format != "json") {
		return errors.New("unexpected script arguments or output format; use --help")
	}
	switch action {
	case "show", "run":
		if !aibScriptID(id, "scr_") {
			return errors.New("a valid scr_ ID is required")
		}
	case "status", "logs", "cancel", "progress":
		if !aibScriptID(id, "srun_") || after < 0 {
			return errors.New("a valid srun_ ID and nonnegative log cursor are required")
		}
	case "save":
		if id != "" && !aibScriptID(id, "scr_") || version < 0 {
			return errors.New("use a valid script ID and version")
		}
		if id == "" && (name == "" || codePath == "" || kind == "") {
			return errors.New("script creation requires --name, --runtime and --code-file")
		}
		stdinFiles := 0
		for _, path := range []string{codePath, envPath, milestonesPath} {
			if path == "-" {
				stdinFiles++
			}
		}
		if stdinFiles > 1 {
			return errors.New("only one script request file can read stdin")
		}
		if milestonesPath != "" && milestones != "" {
			return errors.New("use --milestones or --milestones-file, not both")
		}
	}
	body := map[string]any{}
	if milestonesPath != "" {
		raw, err := aibScriptFile(milestonesPath, in)
		if err != nil {
			return err
		}
		milestones = string(raw)
	}
	if milestones != "" || milestonesPath != "" {
		var defs []json.RawMessage
		if json.Unmarshal([]byte(milestones), &defs) != nil || defs == nil {
			return errors.New("milestones must be a JSON array")
		}
		body["milestones"] = defs
	}
	method, path := "GET", "/scripts"
	switch action {
	case "list", "save":
		if personal && project != "" {
			return errors.New("--project cannot be combined with --personal")
		}
		if id == "" {
			if !personal && project == "" {
				project = os.Getenv("AIB_PROJECT_ID")
			}
			scope := "personal"
			if project != "" {
				if !safeID.MatchString(project) {
					return errors.New("project must be a valid project ID")
				}
				scope = "project"
				body["projectId"] = project
			}
			body["scope"] = scope
			if action == "list" {
				q := url.Values{"scope": {scope}}
				if project != "" {
					q.Set("projectId", project)
				}
				path += "?" + q.Encode()
			}
		} else if project != "" || personal {
			return errors.New("an existing script keeps its scope")
		}
		if action == "save" {
			method = "POST"
			if id != "" {
				path += "/" + id
			}
			values := map[string]struct {
				key   string
				value any
			}{
				"name": {"name", name}, "description": {"description", description}, "runtime": {"runtime", kind}, "exec-mode": {"execMode", mode},
				"branch": {"repoBranch", branch}, "machine": {"machineId", machine}, "concurrency": {"concurrencyPolicy", policy},
				"max-parallel": {"maxParallel", parallel}, "timeout": {"timeoutSeconds", timeout}, "cron": {"cronExpr", cronExpr},
				"cron-tz": {"cronTz", zone}, "cron-enabled": {"cronEnabled", cronEnabled}, "on-failure-source": {"onFailureSourceId", failureSource},
				"expected-version": {"expectedVersion", version},
			}
			fs.Visit(func(f *flag.Flag) {
				if v, ok := values[f.Name]; ok {
					body[v.key] = v.value
				}
			})
			if codePath != "" {
				code, err := aibScriptFile(codePath, in)
				if err != nil {
					return err
				}
				body["code"] = string(code)
			}
			if envPath != "" {
				raw, err := aibScriptFile(envPath, in)
				if err != nil {
					return err
				}
				var env []json.RawMessage
				if json.Unmarshal(raw, &env) != nil || env == nil {
					return errors.New("environment file must contain a JSON array")
				}
				body["envVars"] = env
			}
		}
	case "show":
		path += "/" + id
	case "run":
		method, path = "POST", "/scripts/"+id+"/run"
		if inputPath != "" {
			input, err := aibScriptFile(inputPath, in)
			if err != nil {
				return err
			}
			if !json.Valid(input) {
				return errors.New("input file must contain valid JSON")
			}
			body["input"] = json.RawMessage(input)
		}
		if branch != "" {
			body["branch"] = branch
		}
		if machine != "" {
			body["machineId"] = machine
		}
	case "status":
		path = "/script-runs/" + id
	case "cancel":
		method, path = "POST", "/script-runs/"+id+"/cancel"
	case "progress":
		method, path = "POST", "/script-runs/"+id+"/progress"
		values := map[string]any{"step": step, "label": stepLabel, "status": stepStatus, "percent": percent, "detail": detail}
		fs.Visit(func(f *flag.Flag) {
			if value, ok := values[f.Name]; ok {
				body[f.Name] = value
			}
		})
		if percent < 0 || percent > 100 {
			return errors.New("--percent must be between 0 and 100")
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
	if action == "logs" {
		return followAIBScriptLogs(ctx, client, out, id, *format, after, follow)
	}
	var payload any
	if method == "POST" {
		payload = body
	}
	raw, _, err := client.request(ctx, method, path, payload)
	if err != nil {
		return err
	}
	if action == "run" && waitRun {
		var run aibScriptRun
		if err = json.Unmarshal(raw, &run); err != nil || !aibScriptID(run.Run.ID, "srun_") {
			return errors.New("API returned invalid script run metadata")
		}
		for !aibScriptTerminal(run.Run.Status) {
			if !wait(ctx, 250*time.Millisecond) {
				return ctx.Err()
			}
			raw, _, err = client.request(ctx, "GET", "/script-runs/"+run.Run.ID, nil)
			if err != nil {
				return err
			}
			if err = json.Unmarshal(raw, &run); err != nil {
				return err
			}
		}
		if err = printAIB(out, raw, *format); err != nil {
			return err
		}
		if run.Run.Status != "succeeded" {
			return fmt.Errorf("script run %s %s", run.Run.ID, run.Run.Status)
		}
		return nil
	}
	return printAIB(out, raw, *format)
}

func aibScriptFile(path string, in io.Reader) ([]byte, error) {
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		in = file
	}
	raw, err := io.ReadAll(io.LimitReader(in, (1<<20)+1))
	if len(raw) > 1<<20 {
		return nil, errors.New("script request file exceeds 1 MiB")
	}
	return raw, err
}

type aibScriptRun struct {
	Run struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	} `json:"run"`
}

func aibScriptTerminal(status string) bool {
	return status == "succeeded" || status == "failed" || status == "canceled" || status == "timed_out"
}

func followAIBScriptLogs(ctx context.Context, c *aibClient, out io.Writer, id, format string, after int, follow bool) error {
	for {
		path := "/script-runs/" + id + "/logs?afterSeq=" + strconv.Itoa(after)
		raw, _, err := c.request(ctx, "GET", path, nil)
		if err != nil {
			return err
		}
		var page struct {
			aibScriptRun
			Chunks []struct {
				Chunk  string `json:"chunk"`
				Stream string `json:"stream"`
			} `json:"chunks"`
			NextSeq int `json:"nextSeq"`
		}
		if err = json.Unmarshal(raw, &page); err != nil {
			return err
		}
		if len(page.Chunks) > 0 {
			if page.NextSeq <= after {
				return errors.New("API returned a non-advancing script log cursor")
			}
			if format == "json" {
				if err = printAIB(out, raw, "compact"); err != nil {
					return err
				}
			} else {
				for _, chunk := range page.Chunks {
					if _, err = io.WriteString(out, chunk.Chunk); err != nil {
						return err
					}
					if chunk.Stream == "system" && !strings.HasSuffix(chunk.Chunk, "\n") {
						if _, err = io.WriteString(out, "\n"); err != nil {
							return err
						}
					}
				}
			}
			after = page.NextSeq
			continue
		}
		if !follow || aibScriptTerminal(page.Run.Status) {
			return nil
		}
		if !wait(ctx, 300*time.Millisecond) {
			return ctx.Err()
		}
	}
}
