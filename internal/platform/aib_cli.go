package platform

import (
	"bytes"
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
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const aibHelp = `aib — AI Builder project runtime
Usage:
  aib status [--format compact|json]
  aib memory index [--project ID | --library ID | --global]
  aib memory search --query TEXT [--project ID | --library ID | --global]
  aib memory read ID
  aib memory save --title TEXT --summary TEXT --content-file PATH [--id ID --expected-version N] [--project ID | --library ID | --global]
  aib session read ID [--view turns|result|events] [--from N --to M] [--full]
  aib session send ID --message TEXT
  aib session targets [--machine ID] [--inspect HARNESS]
  aib session start --harness ID (--prompt TEXT | --prompt-file PATH) [--title TEXT] [--machine ID] [--cwd DIR] [--model ID] [--option key=val]... [--watch=true|false]
  aib session watch ID
  aib session wait ID [--timeout 20s]
  aib session answer ID --request ID --option ID
  aib session cancel ID
  aib skill list
  aib skill pull SLUG_OR_ID [--dest DIR]
  aib file list [--project ID | --personal]
  aib file upload PATH [--name NAME] [--project ID | --personal]
  aib file download ID --out PATH
  aib file delete ID [--expected-version N]
  aib file volumes
  aib file ls VOLUME_ID_OR_SLUG [PATH]
  aib file pull VOLUME_ID_OR_SLUG REMOTE_PATH --out LOCAL_PATH
  aib file push LOCAL_PATH VOLUME_ID_OR_SLUG REMOTE_PATH [--overwrite]
  aib table list [--project ID | --personal]
  aib table create NAME [--project ID | --personal]
  aib table schema ID
  aib table query ID [--filter JSON] [--sort JSON] [--cursor CURSOR] [--min-revision N]
  aib table get ID ROW_ID
  aib table append|upsert|patch ID --file PATH
  aib table claim ID [--limit N] [--lease-seconds N]
  aib table release ID --claim-token TOKEN
  aib table delete-rows ID --row ROW_ID
  aib script list [--project ID | --personal]
  aib script show ID
  aib script save --name NAME --runtime python|node|shell --code-file PATH [--milestones JSON | --milestones-file PATH]
  aib script run ID [--input-file PATH] [--wait]
  aib script status RUN_ID
  aib script progress [--run RUN_ID] [--step ID] [--status STATUS] [--percent N]
  aib script logs RUN_ID [--follow]
  aib script cancel RUN_ID
  aib event sources [--project ID | --personal]
  aib event create-source --name NAME [--project ID | --personal]
  aib event emit SOURCE_ID --summary TEXT [--payload-file PATH] [--dedup-key KEY]
  aib event read EVENT_ID
  aib event subscribe SOURCE_ID --target-kind KIND --target ID [--config-file PATH]
  aib event deliveries [--source ID] [--event ID] [--subscription ID]
  aib event replay DELIVERY_ID
  aib message channels [--project ID | --personal]
  aib message send CHANNEL_ID --text TEXT [--title SUBJECT] [--to RECIPIENT] [--payload-file PATH]
  aib device list
  aib device query ID [--kind namespaces|workloads|pods|services|nodes] [--namespace NS] [--limit N] [--path /api/...]
  aib device logs ID [--namespace NS --pod POD --container C | --path /var/log/...] [--tail 200]
  aib device exec ID [--namespace NS --pod POD --container C] [--action restart|scale --workload-kind K --name N --uid U --replicas R] [--method M --path /... --body TEXT] [--timeout 30s] [-- COMMAND...]
  aib auth login --endpoint URL [--email EMAIL --password-stdin | --token-stdin]
  aib auth status
  aib auth logout
All data commands accept --format compact|json. Memory, file, table, script, event source and channel scope default to AIB_PROJECT_ID.
Use --help on a command for its flags. Credentials live in ~/.aib/credentials.json.
`

type aibCredentials struct {
	Endpoint   string `json:"endpoint"`
	Token      string `json:"token,omitempty"`
	CookieName string `json:"cookieName,omitempty"`
	Cookie     string `json:"cookie,omitempty"`
	CSRF       string `json:"csrf,omitempty"`
}
type aibClient struct {
	credentials aibCredentials
	http        *http.Client
}

func aibEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || u.Scheme != "https" && u.Scheme != "http" {
		return errors.New("endpoint must be an HTTP(S) origin without credentials, path or query")
	}
	return nil
}
func aibCredentialPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".aib", "credentials.json"), nil
}
func loadAIBCredentials() (aibCredentials, error) {
	var c aibCredentials
	if token := os.Getenv("AIB_SESSION_TOKEN"); token != "" {
		return aibCredentials{Endpoint: os.Getenv("AIB_RUNTIME_ENDPOINT"), Token: token}, nil
	}
	if os.Getenv("AIB_RUN_ID") != "" || os.Getenv("AIB_SCRIPT_RUN_ID") != "" || os.Getenv("AIB_SESSION_ID") != "" {
		return c, errors.New("automated runtime is missing its injected AIB_SESSION_TOKEN")
	}
	p, err := aibCredentialPath()
	if err != nil {
		return c, err
	}
	info, err := os.Lstat(p)
	if err != nil {
		return c, fmt.Errorf("sign in with aib auth login: %w", err)
	}
	if !info.Mode().IsRegular() {
		return c, errors.New("credentials must be a regular private file")
	}
	if err := checkPrivateFile(p, info); err != nil {
		return c, err
	}
	if info.Size() > 64<<10 {
		return c, errors.New("credentials exceed 64 KiB")
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return c, err
	}
	err = json.Unmarshal(raw, &c)
	return c, err
}
func newAIBClient(c aibCredentials) (*aibClient, error) {
	if err := aibEndpoint(c.Endpoint); err != nil {
		return nil, err
	}
	if c.Token == "" && c.Cookie == "" {
		return nil, errors.New("no credential; run aib auth login")
	}
	return &aibClient{credentials: c, http: &http.Client{Timeout: 70 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("API redirects are not allowed") }}}, nil
}
func (c *aibClient) open(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var raw []byte
	var err error
	if body != nil {
		raw, err = json.Marshal(body)
		if err != nil {
			return nil, err
		}
	}
	return c.openBody(ctx, method, path, "application/json", bytes.NewReader(raw), int64(len(raw)))
}

func (c *aibClient) openBody(ctx context.Context, method, path, contentType string, body io.Reader, size int64) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.credentials.Endpoint, "/")+"/api/v1"+path, body)
	if err != nil {
		return nil, err
	}
	r.ContentLength = size
	r.Header.Set("Content-Type", contentType)
	if method == "POST" && strings.HasPrefix(path, "/scripts/") && strings.HasSuffix(path, "/run") {
		r.Header.Set("X-AIBuilder-Client", "cli")
	}
	if c.credentials.Token != "" {
		r.Header.Set("Authorization", "Bearer "+c.credentials.Token)
	}
	if c.credentials.Cookie != "" {
		r.AddCookie(&http.Cookie{Name: c.credentials.CookieName, Value: c.credentials.Cookie})
	}
	if method != "GET" {
		if c.credentials.Token == "" {
			r.Header.Set("Origin", strings.TrimRight(c.credentials.Endpoint, "/"))
			r.Header.Set("X-AIBuilder-Request", "1")
			r.Header.Set("X-CSRF-Token", c.credentials.CSRF)
		}
		r.Header.Set("Idempotency-Key", randomID())
	}
	response, err := c.http.Do(r)
	if err != nil {
		return nil, errors.New("AI Builder request failed; check the endpoint and connectivity")
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		defer response.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		if err != nil {
			return nil, err
		}
		var failure struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(raw, &failure)
		message := failure.Error.Message
		for _, secret := range []string{c.credentials.Token, c.credentials.Cookie, c.credentials.CSRF} {
			if secret != "" {
				message = strings.ReplaceAll(message, secret, "[redacted]")
			}
		}
		if len(message) > 2048 {
			message = message[:2048]
		}
		return nil, fmt.Errorf("AI Builder HTTP %d %s: %s", response.StatusCode, failure.Error.Code, message)
	}
	return response, nil
}

func (c *aibClient) request(ctx context.Context, method, path string, body any) (json.RawMessage, *http.Response, error) {
	response, err := c.open(ctx, method, path, body)
	if err != nil {
		return nil, nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	if err != nil {
		return nil, response, err
	}
	if len(raw) > 1<<20 {
		return nil, response, errors.New("API response exceeds 1 MiB")
	}

	if !json.Valid(raw) {
		return nil, response, errors.New("API returned invalid JSON")
	}
	return raw, response, nil
}
func printAIB(out io.Writer, raw json.RawMessage, format string) error {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetEscapeHTML(false)
	if format == "json" {
		encoder.SetIndent("", "  ")
	}
	return encoder.Encode(value)
}

// RunAIB is shared by the executable alias and the `ai-builder-node aib` mode.
func RunAIB(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "help" {
		_, err := io.WriteString(out, aibHelp)
		return err
	}
	domain := args[0]
	args = args[1:]
	action := ""
	if domain == "memory" || domain == "session" || domain == "auth" || domain == "skill" || domain == "device" || domain == "file" || domain == "table" || domain == "script" || domain == "event" || domain == "message" {
		if len(args) == 0 {
			return errors.New("missing subcommand; run aib --help")
		}
		action = args[0]
		args = args[1:]
	}
	if action == "--help" {
		_, err := io.WriteString(out, aibHelp)
		return err
	}
	if domain == "event" || domain == "message" {
		return runAIBEvent(ctx, domain, action, args, in, out)
	}
	if domain == "script" {
		return runAIBScript(ctx, action, args, in, out)
	}
	if domain == "table" {
		return runAIBTable(ctx, action, args, in, out)
	}
	if domain == "skill" {
		return runAIBSkill(ctx, action, args, out)
	}
	if domain == "file" {
		return runAIBFile(ctx, action, args, out)
	}
	if domain == "device" {
		return runAIBDevice(ctx, action, args, out)
	}
	if domain == "session" && action != "read" && action != "send" {
		return runAIBSessionM2(ctx, action, args, in, out)
	}
	f := flag.NewFlagSet("aib "+domain+" "+action, flag.ContinueOnError)
	f.SetOutput(out)
	format := f.String("format", "compact", "compact or json output")
	var library, project, scope, query, title, summary, contentFile, id, message, tags, endpoint, email, view string
	var from, to, version int
	var full, global, passwordStdin, tokenStdin bool
	from, to = -1, -1
	if domain == "memory" {
		f.StringVar(&project, "project", os.Getenv("AIB_PROJECT_ID"), "project ID (defaults to AIB_PROJECT_ID)")
		f.BoolVar(&global, "global", false, "use owner's global memories")
		if action == "index" || action == "search" || action == "save" {
			f.StringVar(&library, "library", "", "independent memory library ID (overrides AIB_PROJECT_ID)")
		}
		switch action {
		case "index":
		case "search":
			f.StringVar(&query, "query", "", "search keywords")
		case "read":
			if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
				id, args = args[0], args[1:]
			}
		case "save":
			f.StringVar(&id, "id", "", "existing memory ID to update")
			f.IntVar(&version, "expected-version", 0, "latest version for an update")
			f.StringVar(&title, "title", "", "memory title")
			f.StringVar(&summary, "summary", "", "when this memory should be read")
			f.StringVar(&contentFile, "content-file", "", "UTF-8 Markdown file, or - for stdin")
			f.StringVar(&tags, "tags", "", "comma-separated tags")
		default:
			return errors.New("unknown memory subcommand; run aib --help")
		}
	} else if domain == "session" {
		if action != "read" && action != "send" {
			return errors.New("unknown session subcommand; run aib --help")
		}
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			id, args = args[0], args[1:]
		}
		if action == "read" {
			f.StringVar(&view, "view", "", "turns (default), result or events")
			f.IntVar(&from, "from", -1, "first turn or event sequence (inclusive)")
			f.IntVar(&to, "to", -1, "last turn or event sequence (inclusive)")
			f.BoolVar(&full, "full", false, "include full event details within the response budget")
		} else {
			f.StringVar(&message, "message", "", "message to deliver to the target inbox")
		}
	} else if domain == "auth" {
		if action != "login" && action != "status" && action != "logout" {
			return errors.New("unknown auth subcommand; run aib --help")
		}
		if action == "login" {
			f.StringVar(&endpoint, "endpoint", os.Getenv("AIB_RUNTIME_ENDPOINT"), "Controller HTTP(S) origin")
			f.StringVar(&email, "email", "", "account email")
			f.BoolVar(&passwordStdin, "password-stdin", false, "read account password from stdin")
			f.BoolVar(&tokenStdin, "token-stdin", false, "read an existing session token from stdin")
		}
	} else if domain != "status" {
		return errors.New("unknown command; run aib --help")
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
	if domain == "auth" && action == "login" {
		return aibLogin(ctx, endpoint, email, passwordStdin, tokenStdin, in, out, *format)
	}
	if domain == "auth" && action == "logout" {
		p, err := aibCredentialPath()
		if err != nil {
			return err
		}
		// Logout removes only this CLI's saved credentials, never injected identity.
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		_, err = io.WriteString(out, "Signed out.\n")
		return err
	}
	credentials, err := loadAIBCredentials()
	if err != nil {
		return err
	}
	client, err := newAIBClient(credentials)
	if err != nil {
		return err
	}
	method, path, body := "GET", "/runtime/status", any(nil)
	if domain == "memory" {
		if library != "" {
			if !safeID.MatchString(library) || !strings.HasPrefix(library, "memlib_") {
				return errors.New("--library requires a valid memlib_ ID")
			}
			explicitProject := false
			f.Visit(func(flag *flag.Flag) {
				if flag.Name == "project" {
					explicitProject = true
				}
			})
			if global || explicitProject {
				return errors.New("--library cannot be combined with --project or --global")
			}
			project = ""
		}
		scope = "global"
		if project != "" && !global {
			scope = "project"
		} else {
			project = ""
		}
		if library != "" {
			scope = "library"
		}
		switch action {
		case "index":
			params := url.Values{"includeGlobal": {strconv.FormatBool(global || project == "" && library == "")}}
			if project != "" {
				params.Set("projectId", project)
			}
			if library != "" {
				params.Set("libraryId", library)
			}
			path = "/memory/index?" + params.Encode()
		case "search":
			if strings.TrimSpace(query) == "" {
				return errors.New("search requires --query")
			}
			method, path = "POST", "/memory/search"
			body = map[string]any{"query": query, "projectId": project, "includeGlobal": global || project == "" && library == ""}
			if library != "" {
				body.(map[string]any)["libraryId"] = library
			}
		case "read":
			if !safeID.MatchString(id) {
				return errors.New("memory read requires a valid ID")
			}
			path = "/memory/items/" + url.PathEscape(id)
		case "save":
			if title == "" || summary == "" || contentFile == "" || id != "" && (version < 1 || !safeID.MatchString(id)) {
				return errors.New("save requires title, summary, content-file and the expected version when updating")
			}
			reader := in
			var file *os.File
			if contentFile != "-" {
				file, err = os.Open(contentFile)
				if err != nil {
					return err
				}
				defer file.Close()
				reader = file
			}
			content, err := io.ReadAll(io.LimitReader(reader, 65537))
			if err != nil {
				return err
			}
			if !utf8.Valid(content) {
				return errors.New("memory content must be valid UTF-8")
			}
			if len(content) > 65536 {
				return errors.New("memory content exceeds 64 KiB")
			}
			method, path = "POST", "/memory/items"
			data := map[string]any{"scope": scope, "projectId": project, "title": title, "summary": summary, "content": string(content)}
			if library != "" {
				data["libraryId"] = library
			}
			if id != "" {
				path += "/" + url.PathEscape(id)
				data["expectedVersion"] = version
			}
			if tags != "" {
				data["tags"] = strings.Split(tags, ",")
			}
			body = data
		}
	} else if domain == "session" {
		if !safeID.MatchString(id) {
			return errors.New("session command requires a valid ID")
		}
		path = "/runtime/sessions/" + url.PathEscape(id) + "/" + action
		if action == "send" {
			if strings.TrimSpace(message) == "" {
				return errors.New("send requires --message")
			}
			method = "POST"
			body = map[string]string{"message": message}
		} else {
			if view != "" && view != "turns" && view != "result" && view != "events" {
				return errors.New("view must be turns, result or events")
			}
			params := url.Values{"full": {strconv.FormatBool(full)}}
			if view != "" {
				params.Set("view", view)
			}
			if from >= 0 {
				params.Set("from", strconv.Itoa(from))
			}
			if to >= 0 {
				params.Set("to", strconv.Itoa(to))
			}
			if from < -1 || to < -1 || from >= 0 && to >= 0 && from > to {
				return errors.New("invalid range")
			}
			path += "?" + params.Encode()
		}
	}
	raw, _, err := client.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	return printAIB(out, raw, *format)
}
func aibLogin(ctx context.Context, endpoint, email string, passwordStdin, tokenStdin bool, in io.Reader, out io.Writer, format string) error {
	if err := aibEndpoint(endpoint); err != nil {
		return err
	}
	if passwordStdin == tokenStdin || passwordStdin && email == "" {
		return errors.New("choose --email EMAIL --password-stdin or --token-stdin")
	}
	raw, err := io.ReadAll(io.LimitReader(in, 8193))
	if err != nil {
		return err
	}
	if len(raw) > 8192 {
		return errors.New("credential input exceeds 8 KiB")
	}
	secret := strings.TrimRight(string(raw), "\r\n")
	if secret == "" {
		return errors.New("credential input is empty")
	}
	c := aibCredentials{Endpoint: strings.TrimRight(endpoint, "/")}
	client := &aibClient{credentials: c, http: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("login redirects are not allowed") }}}
	if tokenStdin {
		if len(secret) != 38 || !strings.HasPrefix(secret, "asess_") {
			return errors.New("expected an asess_ session token")
		}
		c.Token = secret
		client.credentials = c
		if _, _, err := client.request(ctx, "GET", "/runtime/status", nil); err != nil {
			return err
		}
	} else {
		body, response, err := client.request(ctx, "POST", "/auth/login", map[string]string{"email": email, "password": secret})
		if err != nil {
			return err
		}
		var result struct {
			CSRF string `json:"csrfToken"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			return err
		}
		for _, cookie := range response.Cookies() {
			if cookie.Name == "ai_builder_session" || cookie.Name == "__Host-ai_builder_session" {
				c.CookieName, c.Cookie = cookie.Name, cookie.Value
			}
		}
		if c.Cookie == "" || result.CSRF == "" {
			return errors.New("login response did not include account credentials")
		}
		c.CSRF = result.CSRF
	}
	p, err := aibCredentialPath()
	if err != nil {
		return err
	}
	content, err := json.Marshal(c)
	if err != nil {
		return err
	}
	if err := syncAtomic(p, content); err != nil {
		return err
	}
	return printAIB(out, json.RawMessage(`{"authenticated":true}`), format)
}
