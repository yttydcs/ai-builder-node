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
	"unicode"
	"unicode/utf8"
)

const aibHelp = `aib — AI Builder project runtime
Usage:
  aib status [--format compact|json]
  aib workspace info|diff [--format compact|json]
  aib workspace fork --name NAME [--branch BRANCH] [--format compact|json]
  aib memory index [--project ID | --library ID | --global]
  aib memory tree [--project ID | --library ID | --global] [--root ID] [--depth N] [--tag TAG] [--headings]
  aib memory search --query TEXT [--project ID | --library ID | --global] [--subtree ID] [--expand-links 0|1]
  aib memory read ID [--section TEXT] [--with-sources]
  aib memory save --title TEXT --summary TEXT --content-file PATH [--id ID --expected-version N] [--project ID | --library ID | --global]
      [--parent ID | --clear-parent] [--aliases a,b,c] [--order N] [--source kind:path[|label]]... [--sources-file PATH] [--clear-sources]
  aib memory archive ID --expected-version N [--permanent]
  aib session read ID [--view turns|result|events] [--from N --to M] [--full]
  aib session send ID --message TEXT
  aib session targets [--machine ID] [--inspect HARNESS]
  aib session start --harness ID (--prompt TEXT | --prompt-file PATH) [--title TEXT] [--machine ID] [--cwd DIR] [--model ID] [--option key=val]... [--watch=true|false] [--task-key KEY]
  aib session watch ID
  aib session wait ID [--timeout 20s]
  aib session answer ID --request ID --option ID
  aib session cancel ID
  aib case list [--project ID | --personal] [--status STATUS] [--format compact|json]
  aib case show CASE_ID [--format compact|json]
  aib case events CASE --after-seq N
  aib case child PARENT --file JSON
  aib case delegate --project ID --file JSON
  aib case report [--case CASE_ID] --summary TEXT [--commit SHA] [--findings-file JSON]
  aib case protocols [--format json|text]
  aib case handoff --title TEXT --objective TEXT --protocol ID [--workspace ID]
  aib case handoff --file plan.json [--title TEXT] [--objective TEXT] [--protocol ID] [--workspace ID]
  aib case merge-back CASE_ID [--strategy ff|merge] [--format text|json]
  aib automation discover [--project ID | --personal | --system] [--kind KIND] [--cursor CURSOR] [--limit N]
  aib automation validate|dry-run|apply --file JSON_OR_STDIN
  aib automation rollback --target-version N --expected-version M [--project ID | --personal | --system]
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
  aib table delete ID [--format compact|json]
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
  aib event emit SOURCE_ID --summary TEXT [--payload-file PATH] [--dedup-key KEY] [--severity warning|error|critical]
  aib event route --key KEY --title TEXT --summary TEXT [--severity warning|error|critical] [--details-file PATH]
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
type aibHTTPError struct {
	status        int
	code, message string
	conflictFiles []string
}

func (e *aibHTTPError) Error() string {
	base := fmt.Sprintf("AI Builder HTTP %d %s: %s", e.status, e.code, e.message)
	if len(e.conflictFiles) > 0 {
		return fmt.Sprintf("%s\nconflictFiles: %s", base, strings.Join(e.conflictFiles, ", "))
	}
	return base
}

func extractAIBConflictFiles(errorObj, topDetails map[string]any) []string {
	var sources []map[string]any
	if errorObj != nil {
		sources = append(sources, errorObj)
		if nested, ok := errorObj["details"].(map[string]any); ok {
			sources = append(sources, nested)
		}
	}
	if topDetails != nil {
		sources = append(sources, topDetails)
	}
	for _, src := range sources {
		rawList, ok := src["conflictFiles"].([]any)
		if !ok || len(rawList) == 0 {
			continue
		}
		files := make([]string, 0, len(rawList))
		for _, item := range rawList {
			if name, ok := item.(string); ok && name != "" {
				files = append(files, aibTerminalText(name))
			}
		}
		if len(files) > 0 {
			return files
		}
	}
	return nil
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
func injectedAIBCredentials() (aibCredentials, bool) {
	endpoint := os.Getenv("AIB_RUNTIME_ENDPOINT")
	if key := os.Getenv("AIB_RUNTIME_RELAY_KEY"); key != "" {
		return aibCredentials{Endpoint: endpoint, Token: key}, true
	}
	if token := os.Getenv("AIB_SESSION_TOKEN"); token != "" {
		return aibCredentials{Endpoint: endpoint, Token: token}, true
	}
	return aibCredentials{}, false
}

func loadAIBCredentials() (aibCredentials, error) {
	var c aibCredentials
	if injected, ok := injectedAIBCredentials(); ok {
		return injected, nil
	}
	if os.Getenv("AIB_RUN_ID") != "" || os.Getenv("AIB_SCRIPT_RUN_ID") != "" || os.Getenv("AIB_SESSION_ID") != "" {
		return c, errors.New("automated runtime is missing its injected AI Builder credential")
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
			Error   map[string]any `json:"error"`
			Details map[string]any `json:"details"`
		}
		_ = json.Unmarshal(raw, &failure)
		code := stringValue(failure.Error, "code")
		message := stringValue(failure.Error, "message")
		conflictFiles := extractAIBConflictFiles(failure.Error, failure.Details)
		for _, secret := range []string{c.credentials.Token, c.credentials.Cookie, c.credentials.CSRF} {
			if secret != "" {
				message = strings.ReplaceAll(message, secret, "[redacted]")
				for i, name := range conflictFiles {
					conflictFiles[i] = strings.ReplaceAll(name, secret, "[redacted]")
				}
			}
		}
		if len(message) > 2048 {
			message = message[:2048]
		}
		return nil, &aibHTTPError{status: response.StatusCode, code: code, message: message, conflictFiles: conflictFiles}
	}
	return response, nil
}

const aibResponseLimit int64 = 1 << 20

func (c *aibClient) request(ctx context.Context, method, path string, body any) (json.RawMessage, *http.Response, error) {
	return c.requestWithLimit(ctx, method, path, body, aibResponseLimit)
}

func (c *aibClient) requestWithLimit(ctx context.Context, method, path string, body any, limit int64) (json.RawMessage, *http.Response, error) {
	response, err := c.open(ctx, method, path, body)
	if err != nil {
		return nil, nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return nil, response, err
	}
	if int64(len(raw)) > limit {
		return nil, response, fmt.Errorf("API response exceeds %d MiB", limit>>20)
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
	if domain == "workspace" {
		return runAIBWorkspace(ctx, args, out)
	}
	if domain == "git-credential" {
		return runAIBGitCredential(ctx, args, in, out)
	}
	action := ""
	if domain == "memory" || domain == "session" || domain == "auth" || domain == "skill" || domain == "device" || domain == "file" || domain == "table" || domain == "script" || domain == "event" || domain == "message" || domain == "automation" || domain == "case" {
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
	if domain == "automation" {
		return runAIBAutomation(ctx, action, args, in, out)
	}
	if domain == "case" {
		return runAIBCase(ctx, action, args, in, out)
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
	var root, subtree, section, parent, aliases, tag, sourcesFile string
	var sourceSpecs aibStringList
	var from, to, version int
	var depth, expandLinks, order int
	var full, global, passwordStdin, tokenStdin bool
	var headings, clearParent, permanent, withSources, clearSources bool
	from, to = -1, -1
	if domain == "memory" {
		f.StringVar(&project, "project", os.Getenv("AIB_PROJECT_ID"), "project ID (defaults to AIB_PROJECT_ID)")
		f.BoolVar(&global, "global", false, "use owner's global memories")
		if action == "index" || action == "tree" || action == "search" || action == "save" {
			f.StringVar(&library, "library", "", "independent memory library ID (overrides AIB_PROJECT_ID)")
		}
		switch action {
		case "index":
		case "tree":
			f.StringVar(&root, "root", "", "browse the subtree rooted at this memory ID")
			f.IntVar(&depth, "depth", 6, "maximum tree levels (1..8)")
			f.StringVar(&tag, "tag", "", "filter by tag")
			f.BoolVar(&headings, "headings", false, "include Markdown headings")
		case "search":
			f.StringVar(&query, "query", "", "search keywords")
			f.StringVar(&subtree, "subtree", "", "search within this memory subtree")
			f.IntVar(&expandLinks, "expand-links", 0, "include one hop of linked items (0 or 1)")
		case "read", "archive":
			if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
				id, args = args[0], args[1:]
			}
			if action == "read" {
				f.StringVar(&section, "section", "", "read a Markdown section by heading text or slug")
				f.BoolVar(&withSources, "with-sources", false, "include hidden provenance sources (code/doc/url/session/table)")
			} else {
				f.IntVar(&version, "expected-version", 0, "latest memory version (required)")
				f.BoolVar(&permanent, "permanent", false, "permanently delete the item and its history")
			}
		case "save":
			f.StringVar(&id, "id", "", "existing memory ID to update")
			f.IntVar(&version, "expected-version", 0, "latest version for an update")
			f.StringVar(&title, "title", "", "memory title")
			f.StringVar(&summary, "summary", "", "when this memory should be read")
			f.StringVar(&contentFile, "content-file", "", "UTF-8 Markdown file, or - for stdin")
			f.StringVar(&tags, "tags", "", "comma-separated tags")
			f.StringVar(&parent, "parent", "", "parent memory ID in the same scope")
			f.BoolVar(&clearParent, "clear-parent", false, "move the item to the root")
			f.StringVar(&aliases, "aliases", "", "comma-separated aliases (empty to clear)")
			f.IntVar(&order, "order", 0, "sibling sort order")
			f.Var(&sourceSpecs, "source", "repeatable hidden provenance source (kind:path or kind:path|label)")
			f.StringVar(&sourcesFile, "sources-file", "", "JSON file containing an array of {kind,path,label} provenance sources")
			f.BoolVar(&clearSources, "clear-sources", false, "clear all hidden provenance sources on update")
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
		explicit := map[string]bool{}
		f.Visit(func(flag *flag.Flag) { explicit[flag.Name] = true })
		if library != "" {
			if !safeID.MatchString(library) || !strings.HasPrefix(library, "memlib_") {
				return errors.New("--library requires a valid memlib_ ID")
			}
			if global || explicit["project"] {
				return errors.New("--library cannot be combined with --project or --global")
			}
			project = ""
		}
		if action == "tree" && global && explicit["project"] {
			return errors.New("--global cannot be combined with --project")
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
		case "index", "tree":
			params := url.Values{"includeGlobal": {strconv.FormatBool(global || project == "" && library == "")}}
			if project != "" {
				params.Set("projectId", project)
			}
			if library != "" {
				params.Set("libraryId", library)
			}
			if action == "tree" {
				if explicit["root"] && !aibMemoryID(root) {
					return errors.New("--root requires a valid mem_ ID")
				}
				if depth < 1 || depth > 8 {
					return errors.New("--depth must be between 1 and 8")
				}
				if root != "" {
					params.Set("rootId", root)
				}
				if explicit["depth"] {
					params.Set("depth", strconv.Itoa(depth))
				}
				if tag != "" {
					params.Set("tag", tag)
				}
				if headings {
					params.Set("includeHeadings", "true")
				}
			}
			path = "/memory/" + action + "?" + params.Encode()
		case "search":
			if strings.TrimSpace(query) == "" {
				return errors.New("search requires --query")
			}
			method, path = "POST", "/memory/search"
			if explicit["subtree"] && !aibMemoryID(subtree) {
				return errors.New("--subtree requires a valid mem_ ID")
			}
			if expandLinks != 0 && expandLinks != 1 {
				return errors.New("--expand-links must be 0 or 1")
			}
			data := map[string]any{"query": query, "projectId": project, "includeGlobal": global || project == "" && library == ""}
			if library != "" {
				data["libraryId"] = library
			}
			if subtree != "" {
				data["subtreeId"] = subtree
			}
			if explicit["expand-links"] {
				data["expandLinks"] = expandLinks
			}
			body = data
		case "read":
			if !safeID.MatchString(id) {
				return errors.New("memory read requires a valid ID")
			}
			path = "/memory/items/" + url.PathEscape(id)
			params := url.Values{}
			if section != "" {
				params.Set("section", section)
			}
			if withSources {
				params.Set("includeSources", "true")
			}
			if len(params) > 0 {
				path += "?" + params.Encode()
			}
		case "archive":
			if !aibMemoryID(id) || version < 1 {
				return errors.New("memory archive requires a valid mem_ ID and a positive --expected-version")
			}
			method, path = "POST", "/memory/items/"+url.PathEscape(id)+"/delete"
			data := map[string]any{"expectedVersion": version}
			if permanent {
				data["permanent"] = true
			}
			body = data
		case "save":
			if title == "" || summary == "" || contentFile == "" || id != "" && (version < 1 || !safeID.MatchString(id)) {
				return errors.New("save requires title, summary, content-file and the expected version when updating")
			}
			if explicit["parent"] && clearParent {
				return errors.New("--parent cannot be combined with --clear-parent")
			}
			if explicit["parent"] && !aibMemoryID(parent) {
				return errors.New("--parent requires a valid mem_ ID")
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
			if explicit["parent"] || clearParent {
				data["parentId"] = parent
			}
			if explicit["aliases"] {
				values := []string{}
				if aliases != "" {
					values = strings.Split(aliases, ",")
				}
				data["aliases"] = values
			}
			if explicit["order"] {
				data["sortOrder"] = order
			}
			if clearSources && (len(sourceSpecs) > 0 || sourcesFile != "") {
				return errors.New("--clear-sources cannot be combined with --source or --sources-file")
			}
			if clearSources {
				data["sources"] = []aibMemorySource{}
			} else if len(sourceSpecs) > 0 || sourcesFile != "" {
				sources, err := parseAIBMemorySources(sourceSpecs, sourcesFile)
				if err != nil {
					return err
				}
				data["sources"] = sources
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
	if domain == "memory" && action == "tree" && *format == "compact" {
		return printAIBMemoryTree(out, raw, headings)
	}
	return printAIB(out, raw, *format)
}

func aibMemoryID(id string) bool {
	return strings.HasPrefix(id, "mem_") && len(id) > len("mem_") && safeID.MatchString(id)
}

type aibStringList []string

func (l *aibStringList) String() string { return strings.Join(*l, ",") }
func (l *aibStringList) Set(value string) error {
	*l = append(*l, value)
	return nil
}

type aibMemorySource struct {
	Kind  string `json:"kind"`
	Path  string `json:"path"`
	Label string `json:"label,omitempty"`
}

func parseAIBMemorySources(specs []string, filePath string) ([]aibMemorySource, error) {
	out := make([]aibMemorySource, 0, len(specs))
	if filePath != "" {
		raw, err := os.ReadFile(filePath)
		if err != nil {
			return nil, err
		}
		var fromFile []aibMemorySource
		if err := json.Unmarshal(raw, &fromFile); err != nil {
			return nil, fmt.Errorf("invalid --sources-file JSON: %w", err)
		}
		out = append(out, fromFile...)
	}
	for _, raw := range specs {
		text := strings.TrimSpace(raw)
		if text == "" {
			return nil, errors.New("--source value cannot be empty")
		}
		label := ""
		if idx := strings.LastIndex(text, "|"); idx != -1 {
			label = strings.TrimSpace(text[idx+1:])
			text = strings.TrimSpace(text[:idx])
		}
		kind := "other"
		path := text
		if idx := strings.Index(text, ":"); idx > 0 {
			candidate := strings.ToLower(strings.TrimSpace(text[:idx]))
			switch candidate {
			case "code", "doc", "url", "session", "table", "other":
				kind = candidate
				path = strings.TrimSpace(text[idx+1:])
			}
		}
		if path == "" {
			return nil, errors.New("--source requires a non-empty path")
		}
		out = append(out, aibMemorySource{Kind: kind, Path: path, Label: label})
	}
	return out, nil
}

func printAIBMemoryTree(out io.Writer, raw json.RawMessage, headings bool) error {
	type node struct {
		ID         string `json:"id"`
		Title      string `json:"title"`
		Summary    string `json:"summary"`
		Pinned     bool   `json:"pinned"`
		ChildCount int    `json:"childCount"`
		LinkCount  int    `json:"linkCount"`
		Headings   []struct {
			Level int    `json:"level"`
			Text  string `json:"text"`
		} `json:"headings"`
		Children []node `json:"children"`
	}
	var result struct {
		Nodes        []node `json:"nodes"`
		TotalMatched int    `json:"totalMatched"`
		Truncated    bool   `json:"truncated"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return err
	}
	var output strings.Builder
	shown := 0
	var render func([]node, string)
	render = func(nodes []node, indent string) {
		for _, item := range nodes {
			shown++
			fmt.Fprintf(&output, "%s%s %s", indent, aibTerminalText(item.ID), aibTerminalText(item.Title))
			if item.Pinned {
				output.WriteString(" ★")
			}
			fmt.Fprintf(&output, " [children:%d] [links:%d]", item.ChildCount, item.LinkCount)
			if item.Summary != "" {
				fmt.Fprintf(&output, "  %s", aibTerminalText(item.Summary))
			}
			output.WriteByte('\n')
			if headings {
				for _, heading := range item.Headings {
					if heading.Level >= 1 && heading.Level <= 3 {
						fmt.Fprintf(&output, "%s  %s %s\n", indent, strings.Repeat("#", heading.Level), aibTerminalText(heading.Text))
					}
				}
			}
			render(item.Children, indent+"  ")
		}
	}
	render(result.Nodes, "")
	if result.Truncated {
		fmt.Fprintf(&output, "Showing %d of %d matched memories.\n", shown, result.TotalMatched)
	} else if shown == 0 {
		output.WriteString("No matching memories.\n")
	}
	_, err := io.WriteString(out, output.String())
	return err
}

func aibTerminalText(value string) string {
	if !strings.ContainsFunc(value, unicode.IsControl) {
		return value
	}
	var escaped strings.Builder
	for _, r := range value {
		if unicode.IsControl(r) {
			quoted := strconv.QuoteRune(r)
			escaped.WriteString(quoted[1 : len(quoted)-1])
		} else {
			escaped.WriteRune(r)
		}
	}
	return escaped.String()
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
