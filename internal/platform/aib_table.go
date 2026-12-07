package platform

import (
	"bytes"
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

func runAIBTable(ctx context.Context, action string, args []string, in io.Reader, out io.Writer) error {
	f := flag.NewFlagSet("aib table "+action, flag.ContinueOnError)
	f.SetOutput(out)
	format := f.String("format", "compact", "compact or json output")
	var id, rowID, project, name, desc, primary, file, data, filter, sortJSON, colsCSV, cursor, key, claimToken string
	var personal bool
	var limit, lease int
	var offset, revision int64
	var rowIDs []string

	switch action {
	case "list", "create":
		f.StringVar(&project, "project", "", "project ID (defaults to AIB_PROJECT_ID)")
		f.BoolVar(&personal, "personal", false, "use personal tables")
	default:
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			id, args = args[0], args[1:]
		}
	}
	switch action {
	case "list", "schema", "delete":
	case "create":
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			name, args = args[0], args[1:]
		}
		f.StringVar(&name, "name", name, "table name")
		f.StringVar(&desc, "description", "", "table description")
		f.StringVar(&primary, "primary-column", "", "primary text column name")
		f.StringVar(&file, "file", "", "JSON array of column definitions or - for stdin")
	case "query":
		f.StringVar(&file, "file", "", "JSON query object or - for stdin")
		f.StringVar(&filter, "filter", "", "JSON filter object")
		f.StringVar(&sortJSON, "sort", "", "JSON sort array")
		f.StringVar(&colsCSV, "columns", "", "comma-separated column IDs or names to return")
		f.StringVar(&cursor, "cursor", "", "nextCursor from the previous page")
		f.Int64Var(&offset, "offset", 0, "random-access row offset")
		f.IntVar(&limit, "limit", 0, "maximum rows in this page")
		f.Int64Var(&revision, "min-revision", 0, "wait for this table revision to be searchable")
	case "get":
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			rowID, args = args[0], args[1:]
		}
		f.StringVar(&rowID, "row", rowID, "row ID")
	case "append", "upsert", "patch":
		f.StringVar(&file, "file", "", "JSON rows or request object, or - for stdin")
		f.StringVar(&data, "data", "", "inline JSON rows or request object")
		if action == "upsert" {
			f.StringVar(&key, "key-column", "", "unique column name or ID")
		}
	case "claim":
		f.IntVar(&limit, "limit", 1, "number of rows to claim")
		f.IntVar(&lease, "lease-seconds", 60, "claim duration in seconds")
	case "release", "delete-rows":
		f.Func("row", "row ID (repeatable)", func(id string) error { rowIDs = append(rowIDs, id); return nil })
		if action == "release" {
			f.StringVar(&claimToken, "claim-token", "", "claim token from aib table claim")
		}
	default:
		return errors.New("unknown table subcommand; run aib table --help")
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if action == "delete-rows" || action == "release" {
		rowIDs = append(rowIDs, f.Args()...)
	} else if f.NArg() != 0 {
		return errors.New("unexpected table arguments; see --help")
	}
	if *format != "compact" && *format != "json" {
		return errors.New("format must be compact or json")
	}
	if !aibTableID(id, "tbl_") && action != "list" && action != "create" {
		return errors.New("table command requires a valid tbl_ ID")
	}
	if action == "get" && !aibTableID(rowID, "row_") {
		return errors.New("table get requires a valid row_ ID")
	}
	for _, row := range rowIDs {
		if !aibTableID(row, "row_") {
			return errors.New("expected valid row_ IDs")
		}
	}

	method, path := "GET", "/tables"
	body := map[string]any{}
	var payload any
	switch action {
	case "list", "create":
		if personal && project != "" {
			return errors.New("--project cannot be combined with --personal")
		}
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
			query := url.Values{"scope": {scope}}
			if project != "" {
				query.Set("projectId", project)
			}
			path += "?" + query.Encode()
		} else {
			if strings.TrimSpace(name) == "" {
				return errors.New("table create requires a name")
			}
			method = "POST"
			body["name"], body["description"] = name, desc
			if primary != "" {
				body["primaryColumnName"] = primary
			}
			if file != "" {
				var columns []json.RawMessage
				if err := readAIBTableJSON(file, "", in, &columns); err != nil {
					return err
				}
				body["columns"] = columns
			}
			payload = body
		}
	case "schema":
		path += "/" + id
	case "delete":
		method, path, payload = "POST", path+"/"+id+"/delete", body
	case "get":
		path += "/" + id + "/rows/" + rowID
	case "query":
		method, path = "POST", path+"/"+id+"/query"
		if file != "" {
			if err := readAIBTableJSON(file, "", in, &body); err != nil {
				return err
			}
			if body == nil {
				return errors.New("provide a JSON query object")
			}
		}
		for key, source := range map[string]string{"filter": filter, "sort": sortJSON} {
			if source != "" {
				if !json.Valid([]byte(source)) {
					return fmt.Errorf("--%s requires valid JSON", key)
				}
				body[key] = json.RawMessage(source)
			}
		}
		if colsCSV != "" {
			var parts []string
			for _, p := range strings.Split(colsCSV, ",") {
				if trimmed := strings.TrimSpace(p); trimmed != "" {
					parts = append(parts, trimmed)
				}
			}
			body["selectColumns"] = parts
		}
		if cursor != "" {
			body["cursor"] = cursor
		}
		if offset != 0 {
			body["offset"] = offset
		}
		if limit != 0 {
			body["limit"] = limit
		}
		if revision != 0 {
			body["minRevision"] = revision
		}
		payload = body
	case "append", "upsert", "patch":
		method, path = "POST", path+"/"+id+"/rows/"+action
		var raw json.RawMessage
		if err := readAIBTableJSON(file, data, in, &raw); err != nil {
			return err
		}
		if len(raw) > 0 && raw[0] == '[' {
			body["rows"] = raw
		} else {
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.UseNumber()
			if err := decoder.Decode(&body); err != nil || body == nil {
				return errors.New("provide a JSON array of rows or a request object")
			}
		}
		if key != "" {
			body["keyColumn"] = key
		}
		payload = body
	case "claim":
		method, path = "POST", path+"/"+id+"/rows/claim"
		payload = map[string]int{"limit": limit, "leaseSeconds": lease}
	case "release":
		if claimToken == "" {
			return errors.New("table release requires --claim-token")
		}
		method, path = "POST", path+"/"+id+"/rows/release"
		payload = map[string]any{"claimToken": claimToken, "rowIds": rowIDs}
	case "delete-rows":
		if len(rowIDs) == 0 {
			return errors.New("table delete-rows requires at least one row ID")
		}
		method, path = "POST", path+"/"+id+"/rows/delete"
		payload = map[string]any{"rowIds": rowIDs}
	}

	credentials, err := loadAIBCredentials()
	if err != nil {
		return err
	}
	client, err := newAIBClient(credentials)
	if err != nil {
		return err
	}
	response, err := client.open(ctx, method, path, payload)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return err
	}
	if *format == "json" {
		if !json.Valid(raw) {
			return errors.New("API returned invalid JSON")
		}
		_, err := fmt.Fprintln(out, string(bytes.TrimSpace(raw)))
		return err
	}
	if action != "query" {
		return printAIB(out, raw, *format)
	}
	return printAIBTablePage(ctx, client, out, id, raw)
}

func aibTableID(id, prefix string) bool {
	return strings.HasPrefix(id, prefix) && len(id) > len(prefix) && safeID.MatchString(id)
}

func readAIBTableJSON(path, inline string, in io.Reader, value any) error {
	if inline != "" {
		if path != "" {
			return errors.New("choose --file or --data")
		}
		return json.Unmarshal([]byte(inline), value)
	}
	if path == "" {
		return errors.New("provide JSON with --file or --data")
	}
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		in = file
	}
	decoder := json.NewDecoder(in)
	decoder.UseNumber()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("expected one JSON value")
	}
	return nil
}

type aibTableColumn struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func printAIBTablePage(ctx context.Context, client *aibClient, out io.Writer, id string, raw json.RawMessage) error {
	var page struct {
		Columns []aibTableColumn `json:"columns"`
		Rows    []struct {
			ID    string                     `json:"id"`
			RowID string                     `json:"rowId"`
			Cells map[string]json.RawMessage `json:"cells"`
		} `json:"rows"`
		NextCursor string `json:"nextCursor"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		return err
	}
	if len(page.Columns) == 0 {
		meta, _, err := client.request(ctx, "GET", "/tables/"+id, nil)
		if err != nil {
			return err
		}
		var schema struct {
			Table struct {
				Columns []aibTableColumn `json:"columns"`
			} `json:"table"`
		}
		if err := json.Unmarshal(meta, &schema); err != nil {
			return err
		}
		page.Columns = schema.Table.Columns
	}
	header := []string{"row_id"}
	for _, col := range page.Columns {
		header = append(header, aibTerminalText(col.Name))
	}
	if _, err := fmt.Fprintln(out, strings.Join(header, "\t")); err != nil {
		return err
	}
	values := make([]string, len(header))
	for _, row := range page.Rows {
		values[0] = row.ID
		if values[0] == "" {
			values[0] = row.RowID
		}
		values[0] = aibTerminalText(values[0])
		for i, col := range page.Columns {
			rawValue := row.Cells[col.ID]
			value := string(rawValue)
			if value == "null" {
				value = ""
			} else if len(rawValue) > 0 && rawValue[0] == '"' {
				if err := json.Unmarshal(rawValue, &value); err != nil {
					return err
				}
			}
			values[i+1] = aibTerminalText(value)
		}
		if _, err := fmt.Fprintln(out, strings.Join(values, "\t")); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(out, "nextCursor\t"+aibTerminalText(page.NextCursor))
	return err
}
