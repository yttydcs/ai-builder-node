package platform

import (
	"bytes"
	"encoding/json"
	"strings"
)

const scriptProgressPrefix = "::aib:progress "
const scriptProgressLineLimit = 32 << 10

// Consumes already-redacted stdout. A line can span arbitrary pipe writes;
// ordinary and oversized lines still flow immediately to the log.
type scriptProgressLines struct {
	pending     []byte
	passthrough bool
	log         func([]byte)
	report      func(json.RawMessage)
	secrets     []string
}

func (p *scriptProgressLines) write(chunk []byte) {
	for len(chunk) > 0 {
		end := bytes.IndexByte(chunk, '\n') + 1
		part := chunk
		if end > 0 {
			part = chunk[:end]
		}
		if !p.passthrough && len(p.pending)+len(part) <= scriptProgressLineLimit {
			p.pending = append(p.pending, part...)
			prefix := []byte(scriptProgressPrefix)
			if !bytes.HasPrefix(p.pending, prefix) && !bytes.HasPrefix(prefix, p.pending) {
				p.log(p.pending)
				p.pending = p.pending[:0]
				p.passthrough = true
			}
		} else {
			if len(p.pending) > 0 {
				p.log(p.pending)
				p.pending = p.pending[:0]
			}
			p.log(part)
			p.passthrough = true
		}
		chunk = chunk[len(part):]
		if end > 0 {
			p.finish()
			p.passthrough = false
		}
	}
}

func (p *scriptProgressLines) finish() {
	line := p.pending
	p.pending = p.pending[:0]
	if len(line) == 0 {
		return
	}
	if raw, ok := bytes.CutPrefix(line, []byte(scriptProgressPrefix)); ok {
		var object map[string]any
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if json.Valid(raw) && decoder.Decode(&object) == nil && object != nil {
			// A JSON escape can hide part of a secret from the pipe redactor.
			// Redact decoded strings before queuing either the event or its log.
			clean, _ := json.Marshal(redactScriptProgressJSON(object, p.secrets))
			p.log([]byte(scriptProgressPrefix + string(clean) + "\n"))
			p.report(clean)
			return
		}
	}
	p.log(line)
}

func redactScriptProgressJSON(value any, secrets []string) any {
	switch v := value.(type) {
	case string:
		for _, secret := range secrets {
			if secret != "" {
				v = strings.ReplaceAll(v, secret, "[redacted]")
			}
		}
		return v
	case []any:
		for i, item := range v {
			v[i] = redactScriptProgressJSON(item, secrets)
		}
	case map[string]any:
		clean := make(map[string]any, len(v))
		for key, item := range v {
			clean[redactScriptProgressJSON(key, secrets).(string)] = redactScriptProgressJSON(item, secrets)
		}
		return clean
	}
	return value
}
