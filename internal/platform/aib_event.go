package platform

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"
)

func runAIBEvent(ctx context.Context, domain, action string, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("aib "+domain+" "+action, flag.ContinueOnError)
	fs.SetOutput(out)
	format := fs.String("format", "compact", "compact or json output")
	var id, project, name, description, summary, sender, eventType, dedup, payload, kind, target, options, keyword, text, subject, to, source, event, subscription string
	var personal, disabled bool
	var limit int
	switch domain + " " + action {
	case "event sources", "event create-source", "message channels":
		fs.StringVar(&project, "project", "", "project ID (defaults to AIB_PROJECT_ID)")
		fs.BoolVar(&personal, "personal", false, "use personal scope")
	default:
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			id, args = args[0], args[1:]
		}
	}
	switch domain + " " + action {
	case "event sources", "event read", "event replay", "message channels":
	case "event create-source", "event subscribe":
		fs.StringVar(&name, "name", "", "resource name")
		if action == "create-source" {
			fs.StringVar(&description, "description", "", "source description")
		} else {
			fs.StringVar(&id, "source", id, "event source ID (also accepted as a positional argument)")
			fs.StringVar(&kind, "target-kind", "", "session, script, table or channel")
			fs.StringVar(&target, "target", "", "subscription target ID")
			fs.StringVar(&options, "config-file", "", "JSON subscription settings (filter, columnMappings, tableMode, upsertKeyColumn, messageTemplate)")
			fs.StringVar(&keyword, "keyword", "", "require keyword in the event")
			fs.BoolVar(&disabled, "disabled", false, "create a disabled subscription")
		}
	case "event emit":
		fs.StringVar(&summary, "summary", "", "event summary")
		fs.StringVar(&sender, "sender", "", "sender label")
		fs.StringVar(&eventType, "event-type", "", "event type")
		fs.StringVar(&payload, "payload-file", "", "JSON payload file or - for stdin")
		fs.StringVar(&dedup, "dedup-key", "", "stable deduplication key for retries")
	case "event deliveries":
		fs.StringVar(&source, "source", "", "filter by source ID")
		fs.StringVar(&event, "event", "", "filter by event ID")
		fs.StringVar(&subscription, "subscription", "", "filter by subscription ID")
		fs.IntVar(&limit, "limit", 50, "maximum results")
	case "message send":
		fs.StringVar(&text, "text", "", "message content")
		fs.StringVar(&subject, "title", "", "message subject")
		fs.StringVar(&to, "to", "", "recipient")
		fs.StringVar(&payload, "payload-file", "", "JSON payload file or - for stdin")
	default:
		return errors.New("unknown subcommand; run aib " + domain + " --help")
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 || (*format != "compact" && *format != "json") {
		return errors.New("unexpected arguments or output format; use --help")
	}
	var path, prefix string
	method := "GET"
	query := url.Values{}
	body := map[string]any{}
	switch domain + " " + action {
	case "event sources", "event create-source", "message channels":
		if id != "" || project != "" && personal {
			return errors.New("use --project or --personal")
		}
		if !personal && project == "" {
			project = os.Getenv("AIB_PROJECT_ID")
		}
		scope := "personal"
		if project != "" {
			if !safeID.MatchString(project) {
				return errors.New("invalid project ID")
			}
			scope = "project"
			body["projectId"] = project
			query.Set("projectId", project)
		}
		query.Set("scope", scope)
		path = "/event-sources"
		if domain == "message" {
			path = "/channels"
		}
		if action == "create-source" {
			if strings.TrimSpace(name) == "" {
				return errors.New("--name is required")
			}
			method = "POST"
			body["scope"], body["name"], body["description"] = scope, name, description
			query = nil
		}
	case "event emit":
		prefix = "evsrc_"
		if strings.TrimSpace(summary) == "" {
			return errors.New("--summary is required")
		}
		method, path = "POST", "/event-sources/"+id+"/emit"
		body["summary"], body["sender"], body["eventType"], body["dedupKey"] = summary, sender, eventType, dedup
	case "event read":
		prefix, path = "evt_", "/events/"+id
	case "event subscribe":
		prefix, method, path = "evsrc_", "POST", "/event-sources/"+id+"/subscriptions"
		if options != "" {
			raw, err := aibScriptFile(options, in)
			if err != nil {
				return err
			}
			if json.Unmarshal(raw, &body) != nil || body == nil {
				return errors.New("subscription config file must contain a JSON object")
			}
		}
		kinds := map[string]string{"session": "session_", "script": "scr_", "table": "tbl_", "channel": "ch_"}
		p, ok := kinds[kind]
		if !ok || !aibScriptID(target, p) {
			return errors.New("--target-kind and matching --target ID are required")
		}
		body["targetKind"], body["targetId"] = kind, target
		if name != "" {
			body["name"] = name
		}
		if keyword != "" {
			filter, _ := body["filter"].(map[string]any)
			if filter == nil {
				filter = map[string]any{}
			}
			filter["keyword"] = keyword
			body["filter"] = filter
		}
		if disabled {
			body["enabled"] = false
		}
	case "event deliveries":
		if id != "" || limit < 1 || source != "" && !aibScriptID(source, "evsrc_") || event != "" && !aibScriptID(event, "evt_") || subscription != "" && !aibScriptID(subscription, "sub_") {
			return errors.New("use valid delivery filters and a positive --limit")
		}
		path = "/event-deliveries"
		query.Set("limit", strconv.Itoa(limit))
		if source != "" {
			query.Set("sourceId", source)
		}
		if event != "" {
			query.Set("eventId", event)
		}
		if subscription != "" {
			query.Set("subscriptionId", subscription)
		}
	case "event replay":
		prefix, method, path = "dlv_", "POST", "/event-deliveries/"+id+"/replay"
	case "message send":
		prefix, method, path = "ch_", "POST", "/channels/"+id+"/send"
		if strings.TrimSpace(text) == "" && payload == "" {
			return errors.New("--text or --payload-file is required")
		}
		body["text"], body["subject"], body["to"] = text, subject, to
	}
	if prefix != "" && !aibScriptID(id, prefix) {
		return errors.New("a valid " + prefix + " ID is required")
	}
	if payload != "" {
		raw, err := aibScriptFile(payload, in)
		if err != nil {
			return err
		}
		if !json.Valid(raw) {
			return errors.New("payload file must contain valid JSON")
		}
		body["payload"] = json.RawMessage(raw)
	}
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	credentials, err := loadAIBCredentials()
	if err != nil {
		return err
	}
	client, err := newAIBClient(credentials)
	if err != nil {
		return err
	}
	if method == "GET" {
		body = nil
	}
	raw, _, err := client.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	return printAIB(out, raw, *format)
}
