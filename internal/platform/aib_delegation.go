package platform

import (
	"context"
	"errors"
	"flag"
	"io"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

type aibOptions map[string]string

func (o *aibOptions) String() string { return "" }
func (o *aibOptions) Set(value string) error {
	key, val, ok := strings.Cut(value, "=")
	if !ok || strings.TrimSpace(key) == "" || val == "" {
		return errors.New("option must be key=val")
	}
	if *o == nil {
		*o = aibOptions{}
	}
	(*o)[key] = val
	return nil
}

func runAIBSessionM2(ctx context.Context, action string, args []string, in io.Reader, out io.Writer) error {
	f := flag.NewFlagSet("aib session "+action, flag.ContinueOnError)
	f.SetOutput(out)
	format := f.String("format", "compact", "compact or json output")
	var id, machine, harness, inspect, cwd, title, model, prompt, promptFile, request, option string
	var options aibOptions
	watch := true
	var taskKey string
	var worktree, syncUncommitted bool
	timeout := 20 * time.Second
	switch action {
	case "targets":
		f.StringVar(&machine, "machine", "", "filter by machine ID")
		f.StringVar(&inspect, "inspect", "", "inspect the Harness's real models and config options")
	case "start":
		f.StringVar(&harness, "harness", "", "required Harness ID")
		f.StringVar(&prompt, "prompt", "", "initial prompt (choose prompt or prompt-file)")
		f.StringVar(&promptFile, "prompt-file", "", "UTF-8 prompt file, or - for stdin")
		f.StringVar(&title, "title", "", "child session title")
		f.StringVar(&machine, "machine", "", "target machine (defaults to capability routing)")
		f.StringVar(&cwd, "cwd", "", "working directory (defaults to scoped inheritance)")
		f.StringVar(&model, "model", "", "native model ID")
		f.Var(&options, "option", "native config key=val; repeat for multiple options")
		f.StringVar(&taskKey, "task-key", "", "stable task key for delegation retries")
		f.BoolVar(&worktree, "worktree", false, "isolate this session in a Git worktree")
		f.BoolVar(&syncUncommitted, "sync-uncommitted", false, "transfer local git diff HEAD into a new worktree")
		f.BoolVar(&watch, "watch", true, "wake the parent when the child stops or needs permission")
	case "watch", "wait", "answer", "cancel":
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			id, args = args[0], args[1:]
		}
		if action == "wait" {
			f.DurationVar(&timeout, "timeout", timeout, "bounded wait duration (maximum 60s)")
		}
		if action == "answer" {
			f.StringVar(&request, "request", "", "pending permission request ID")
			f.StringVar(&option, "option", "", "native permission option ID")
		}
	default:
		return errors.New("unknown session subcommand; run aib session --help")
	}
	f.Usage = func() {
		usage := "aib session " + action
		if action != "targets" && action != "start" {
			usage += " ID"
		}
		io.WriteString(out, "Usage: "+usage+" [flags]\n")
		f.PrintDefaults()
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected arguments; run this command with --help")
	}
	if *format != "compact" && *format != "json" {
		return errors.New("format must be compact or json")
	}
	method, path, body := "POST", "/runtime/sessions/"+url.PathEscape(id)+"/"+action, any(map[string]any{})
	switch action {
	case "targets":
		params := url.Values{}
		if machine != "" {
			params.Set("machineId", machine)
		}
		if inspect != "" {
			params.Set("inspectHarnessId", inspect)
		}
		method, path = "GET", "/runtime/targets"
		if len(params) > 0 {
			path += "?" + params.Encode()
		}
		body = nil
	case "start":
		promptSet := false
		f.Visit(func(v *flag.Flag) {
			if v.Name == "prompt" {
				promptSet = true
			}
		})
		if harness == "" || promptSet == (promptFile != "") {
			return errors.New("start requires --harness and exactly one of --prompt or --prompt-file")
		}
		if promptFile != "" {
			reader := in
			if promptFile != "-" {
				file, err := os.Open(promptFile)
				if err != nil {
					return err
				}
				defer file.Close()
				reader = file
			}
			raw, err := io.ReadAll(io.LimitReader(reader, 400001))
			if err != nil {
				return err
			}
			prompt = string(raw)
		}
		if strings.TrimSpace(prompt) == "" || !utf8.ValidString(prompt) || utf8.RuneCountInString(prompt) > 100000 {
			return errors.New("prompt must contain 1..100000 UTF-8 characters")
		}
		path = "/runtime/sessions/start"
		patch := ""
		if syncUncommitted {
			local, err := os.Getwd()
			if err != nil {
				return err
			}
			patch, err = runGit(ctx, local, nil, nil, "diff", "--no-ext-diff", "--no-textconv", "--binary", "HEAD")
			if err != nil {
				return err
			}
			if len(patch) > 512<<10 {
				return errors.New("uncommitted patch exceeds 512 KiB")
			}
			worktree = true
		}
		start := map[string]any{"worktree": worktree, "uncommittedPatch": patch, "harnessId": harness, "prompt": prompt, "title": title, "machineId": machine, "cwd": cwd, "modelId": model, "configOptions": options, "watch": watch}
		if taskKey != "" {
			if !aibRouteKey.MatchString(taskKey) {
				return errors.New("--task-key must contain 1 to 120 letters, digits, or one of _ . : / -")
			}
			start["taskKey"] = taskKey
		}
		body = start
	case "wait":
		if timeout < 0 || timeout > 60*time.Second {
			return errors.New("timeout must be between 0s and 60s")
		}
		body = map[string]any{"timeoutMs": timeout.Milliseconds()}
	case "answer":
		if !safeID.MatchString(request) || !safeID.MatchString(option) {
			return errors.New("answer requires valid --request and --option IDs")
		}
		body = map[string]string{"requestId": request, "optionId": option}
	}
	if action != "targets" && action != "start" && !safeID.MatchString(id) {
		return errors.New("session command requires a valid ID")
	}
	credentials, err := loadAIBCredentials()
	if err != nil {
		return err
	}
	client, err := newAIBClient(credentials)
	if err != nil {
		return err
	}
	raw, _, err := client.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	return printAIB(out, raw, *format)
}
