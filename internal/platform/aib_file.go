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
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type aibFile struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Size      int64  `json:"size"`
	MediaType string `json:"mediaType"`
	Version   int    `json:"version"`
}

func (file aibFile) print(out io.Writer) error {
	_, err := fmt.Fprintf(out, "%s  %d  %s  %s\n", file.ID, file.Size, file.MediaType, file.Name)
	return err
}

func runAIBFile(ctx context.Context, action string, args []string, out io.Writer) error {
	switch action {
	case "volumes", "ls", "pull", "push":
		return runAIBDrive(ctx, action, args, out)
	}
	f := flag.NewFlagSet("aib file "+action, flag.ContinueOnError)
	f.SetOutput(out)
	format := f.String("format", "compact", "compact or json output")
	var subject, name, project, destination string
	var personal bool
	var version int
	switch action {
	case "list", "upload", "download", "delete":
	default:
		return errors.New("unknown file subcommand; run aib file --help")
	}
	if action != "list" && len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		subject, args = args[0], args[1:]
	}
	if action == "list" || action == "upload" {
		f.StringVar(&project, "project", "", "project ID (defaults to AIB_PROJECT_ID)")
		f.BoolVar(&personal, "personal", false, "use personal files")
	}
	switch action {
	case "upload":
		f.StringVar(&name, "name", "", "uploaded filename (defaults to local filename)")
	case "download":
		f.StringVar(&destination, "out", "", "local destination path")
	case "delete":
		f.Func("expected-version", "expected file version (defaults to current version)", func(value string) error {
			parsed, err := strconv.Atoi(value)
			if err != nil || parsed < 1 {
				return errors.New("expected-version must be a positive integer")
			}
			version = parsed
			return nil
		})
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected file arguments; run this command with --help")
	}
	if *format != "compact" && *format != "json" {
		return errors.New("format must be compact or json")
	}
	switch action {
	case "list", "upload":
		if personal && project != "" {
			return errors.New("--project cannot be combined with --personal")
		}
		if !personal && project == "" {
			project = os.Getenv("AIB_PROJECT_ID")
		}
		if project != "" && !safeID.MatchString(project) {
			return errors.New("project must be a valid project ID")
		}
		if action == "upload" && subject == "" {
			return errors.New("file upload requires a local path")
		}
	case "download", "delete":
		if !safeID.MatchString(subject) {
			return errors.New("file command requires a valid file ID")
		}
		if action == "download" && destination == "" {
			return errors.New("file download requires --out PATH")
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
	const path = "/assets"
	switch action {
	case "list":
		endpoint := path
		if project != "" {
			endpoint += "?" + url.Values{"projectId": {project}}.Encode()
		}
		response, err := client.open(ctx, "GET", endpoint, nil)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		var raw json.RawMessage
		if err := json.NewDecoder(response.Body).Decode(&raw); err != nil {
			return err
		}
		if *format == "json" {
			return printAIB(out, raw, *format)
		}
		var result struct {
			Assets []aibFile `json:"assets"`
		}
		if err := json.Unmarshal(raw, &result); err != nil {
			return err
		}
		for _, file := range result.Assets {
			if err := file.print(out); err != nil {
				return err
			}
		}
		return nil
	case "upload":
		if name == "" {
			name = filepath.Base(subject)
		}
		content, err := readAIBUpload(subject)
		if err != nil {
			return err
		}
		raw, _, err := client.request(ctx, "POST", path, struct {
			Name      string `json:"name"`
			ProjectID string `json:"projectId,omitempty"`
			Content   []byte `json:"contentBase64"`
		}{Name: name, ProjectID: project, Content: content})
		if err != nil {
			return err
		}
		if *format == "json" {
			return printAIB(out, raw, *format)
		}
		file, err := aibFileMetadata(raw)
		if err != nil {
			return err
		}
		return file.print(out)
	case "download":
		if err := client.downloadFile(ctx, path+"/"+subject+"/content", destination); err != nil {
			return err
		}
		if *format == "json" {
			return json.NewEncoder(out).Encode(map[string]string{"id": subject, "path": destination})
		}
		_, err := fmt.Fprintln(out, destination)
		return err
	case "delete":
		endpoint := path + "/" + subject
		if version == 0 {
			raw, _, err := client.request(ctx, "GET", endpoint, nil)
			if err != nil {
				return err
			}
			file, err := aibFileMetadata(raw)
			if err != nil {
				return err
			}
			if file.Version < 1 {
				return errors.New("API returned an invalid file version")
			}
			version = file.Version
		}
		raw, _, err := client.request(ctx, "POST", endpoint+"/delete", map[string]int{"expectedVersion": version})
		if err != nil {
			return err
		}
		return printAIB(out, raw, *format)
	}
	return nil
}

func aibFileMetadata(raw json.RawMessage) (aibFile, error) {
	var result struct {
		Asset aibFile `json:"asset"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return aibFile{}, err
	}
	if !safeID.MatchString(result.Asset.ID) {
		return aibFile{}, errors.New("API returned invalid file metadata")
	}
	return result.Asset, nil
}

func readAIBUpload(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("file upload requires a regular file")
	}
	const maxAssetBytes = 64 << 20 // Controller's maximum configurable asset size.
	if info.Size() > maxAssetBytes {
		return nil, errors.New("file exceeds the Controller's maximum upload size of 64 MiB")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	content, err := io.ReadAll(io.LimitReader(file, maxAssetBytes+1))
	if err != nil {
		return nil, err
	}
	if len(content) > maxAssetBytes {
		return nil, errors.New("file exceeds the Controller's maximum upload size of 64 MiB")
	}
	return content, nil
}

func (c *aibClient) downloadFile(ctx context.Context, endpoint, path string) error {
	response, err := c.open(ctx, "GET", endpoint, nil)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	temporary, err := os.CreateTemp(filepath.Dir(path), ".aib-download-*")
	if err != nil {
		return err
	}
	defer os.Remove(temporary.Name())
	_, copyErr := io.Copy(temporary, response.Body)
	if err := errors.Join(copyErr, temporary.Close()); err != nil {
		return fmt.Errorf("download file: %w", err)
	}
	return os.Rename(temporary.Name(), path)
}

const aibVolumesPath = "/storage/volumes"

type aibVolume struct {
	ID   string `json:"id"`
	Slug string `json:"slug"`
	Name string `json:"name"`
}

func (c *aibClient) driveJSON(ctx context.Context, endpoint string, value any) error {
	resp, err := c.open(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(value)
}

func runAIBDrive(ctx context.Context, action string, args []string, out io.Writer) error {
	f := flag.NewFlagSet("aib file "+action, flag.ContinueOnError)
	f.SetOutput(out)
	format := f.String("format", "compact", "compact or json output")
	var destination string
	var overwrite bool
	if action == "pull" {
		f.StringVar(&destination, "out", "", "local destination path")
	}
	if action == "push" {
		f.BoolVar(&overwrite, "overwrite", false, "replace an existing Drive file")
	}
	var positional []string
	for len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		positional, args = append(positional, args[0]), args[1:]
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	positional = append(positional, f.Args()...)
	if *format != "compact" && *format != "json" {
		return errors.New("format must be compact or json")
	}
	var volume, remotePath, source string
	switch action {
	case "volumes":
		if len(positional) != 0 {
			return errors.New("file volumes takes no positional arguments")
		}
	case "ls":
		if len(positional) < 1 || len(positional) > 2 {
			return errors.New("usage: aib file ls VOLUME_ID_OR_SLUG [PATH]")
		}
		volume, remotePath = positional[0], "/"
		if len(positional) == 2 {
			remotePath = positional[1]
		}
	case "pull":
		if len(positional) != 2 || destination == "" {
			return errors.New("usage: aib file pull VOLUME_ID_OR_SLUG REMOTE_PATH --out LOCAL_PATH")
		}
		volume, remotePath = positional[0], positional[1]
	case "push":
		if len(positional) != 3 {
			return errors.New("usage: aib file push LOCAL_PATH VOLUME_ID_OR_SLUG REMOTE_PATH")
		}
		source, volume, remotePath = positional[0], positional[1], positional[2]
	}
	if action != "volumes" {
		if !safeID.MatchString(volume) {
			return errors.New("file command requires a valid volume ID or slug")
		}
		if remotePath == "" || strings.ContainsAny(remotePath, "\\\x00") || slices.Contains(strings.Split(remotePath, "/"), "..") {
			return errors.New("invalid Drive path")
		}
		remotePath = path.Clean("/" + remotePath)
		if action != "ls" && remotePath == "/" {
			return errors.New("Drive path must name a file")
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
	var raw json.RawMessage
	if err := client.driveJSON(ctx, aibVolumesPath, &raw); err != nil {
		return err
	}
	if action == "volumes" && *format == "json" {
		return printAIB(out, raw, *format)
	}
	var listing struct {
		Volumes []aibVolume `json:"volumes"`
	}
	if err := json.Unmarshal(raw, &listing); err != nil {
		return err
	}
	if action == "volumes" {
		for _, volume := range listing.Volumes {
			if _, err := fmt.Fprintf(out, "%s  %s  %s\n", volume.ID, volume.Slug, volume.Name); err != nil {
				return err
			}
		}
		return nil
	}
	index := slices.IndexFunc(listing.Volumes, func(v aibVolume) bool { return v.ID == volume })
	if index < 0 {
		index = slices.IndexFunc(listing.Volumes, func(v aibVolume) bool { return v.Slug == volume })
	}
	if index < 0 {
		return fmt.Errorf("Drive volume %q was not found", volume)
	}
	id := listing.Volumes[index].ID
	if !safeID.MatchString(id) {
		return errors.New("API returned an invalid volume ID")
	}
	endpoint := aibVolumesPath + "/" + id
	query := url.Values{"path": {remotePath}}
	switch action {
	case "ls":
		return client.listDriveEntries(ctx, endpoint+"/entries?"+query.Encode(), *format, out)
	case "pull":
		if err := client.pullDriveFile(ctx, endpoint+"/content?"+query.Encode(), destination); err != nil {
			return err
		}
		if *format == "json" {
			return json.NewEncoder(out).Encode(map[string]string{"volumeId": id, "remotePath": remotePath, "path": destination})
		}
		_, err := fmt.Fprintln(out, destination)
		return err
	case "push":
		query.Set("overwrite", strconv.FormatBool(overwrite))
		return client.pushDriveFile(ctx, endpoint+"/upload?"+query.Encode(), source, *format, out)
	}
	return nil
}

func (c *aibClient) listDriveEntries(ctx context.Context, endpoint, format string, out io.Writer) error {
	var raw json.RawMessage
	if err := c.driveJSON(ctx, endpoint, &raw); err != nil {
		return err
	}
	if format == "json" {
		return printAIB(out, raw, format)
	}
	var result struct {
		Entries []struct {
			Name  string `json:"name"`
			IsDir bool   `json:"isDir"`
			Size  int64  `json:"size"`
		} `json:"entries"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return err
	}
	for _, entry := range result.Entries {
		var err error
		if entry.IsDir {
			_, err = fmt.Fprintln(out, entry.Name+"/")
		} else {
			_, err = fmt.Fprintf(out, "%d  %s\n", entry.Size, entry.Name)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (c aibClient) pullDriveFile(ctx context.Context, endpoint, destination string) error {
	stream := *c.http
	stream.Timeout = 0
	stream.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) != 1 || req.URL.User != nil || (req.URL.Scheme != "https" && req.URL.Scheme != "http") {
			return http.ErrUseLastResponse
		}
		// A presigned Drive URL has its own credentials.
		req.Header.Del("Authorization")
		req.Header.Del("Cookie")
		req.Header.Del("Referer")
		return nil
	}
	c.http = &stream
	return c.downloadFile(ctx, endpoint, destination)
}

func (c aibClient) pushDriveFile(ctx context.Context, endpoint, source, format string, out io.Writer) error {
	info, err := os.Stat(source)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("file push requires a regular local file")
	}
	file, err := os.Open(source)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("file push requires a regular local file")
	}
	var body io.Reader = file
	if info.Size() == 0 {
		body = http.NoBody
	}
	stream := *c.http
	stream.Timeout = 0
	c.http = &stream
	resp, err := c.openBody(ctx, http.MethodPut, endpoint, "application/octet-stream", body, info.Size())
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var raw json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return err
	}
	return printAIB(out, raw, format)
}
