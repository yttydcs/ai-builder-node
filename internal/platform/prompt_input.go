package platform

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

type MessageAttachment struct {
	AssetID     string `json:"assetId"`
	Name        string `json:"name,omitempty"`
	MediaType   string `json:"mediaType,omitempty"`
	Size        int64  `json:"size,omitempty"`
	Previewable bool   `json:"previewable,omitempty"`
}

type PromptAttachment struct {
	AssetID, Name, MediaType, Path string
	Size                           int64
}

type PromptInput struct {
	Text           string
	ModelID        string
	SkillIDs       []string
	ConfigOptions  map[string]string
	Attachments    []PromptAttachment
	FileReferences []string
}

type steerableAdapter interface {
	Steer(context.Context, PromptInput) error
}

type promptInputAdapter interface {
	StartInput(context.Context, PromptInput) (<-chan error, error)
}

func imageAttachment(mediaType string) bool {
	switch mediaType {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
		return true
	}
	return false
}

func attachedText(text string, attachments []PromptAttachment, includeImages bool) string {
	if strings.TrimSpace(text) == "" {
		text = "请查看所附内容。"
	}
	var b strings.Builder
	for _, att := range attachments {
		if !includeImages && imageAttachment(att.MediaType) {
			continue
		}
		if b.Len() == 0 {
			b.WriteString("\n\n<attached_files>\n")
		}
		fmt.Fprintf(&b, "- %s (%s, %d bytes): %s\n", att.Name, att.MediaType, att.Size, att.Path)
	}
	if b.Len() > 0 {
		b.WriteString("</attached_files>")
	}
	return text + b.String()
}

func promptImages(attachments []PromptAttachment) ([]any, error) {
	var images []any
	for _, att := range attachments {
		if !imageAttachment(att.MediaType) {
			continue
		}
		raw, err := os.ReadFile(att.Path)
		if err != nil {
			return nil, fmt.Errorf("read attachment %s: %w", att.Name, err)
		}
		if int64(len(raw)) != att.Size {
			return nil, fmt.Errorf("attachment %s size changed after download", att.Name)
		}
		images = append(images, map[string]any{"type": "image", "data": base64.StdEncoding.EncodeToString(raw), "mimeType": att.MediaType})
	}
	return images, nil
}

func nativePromptImageBytes(request map[string]any) int {
	var blocks []any
	if stringValue(request, "method") == "session/prompt" {
		blocks = arrayValue(objectValue(request, "params"), "prompt")
	} else if stringValue(request, "type") == "prompt" {
		blocks = arrayValue(request, "images")
	}
	bytes, count := 0, 0
	for _, value := range blocks {
		block, _ := value.(map[string]any)
		if stringValue(block, "type") != "image" {
			continue
		}
		data := stringValue(block, "data")
		count++
		if count > 16 || len(data) > base64.StdEncoding.EncodedLen(64<<20) {
			return 0
		}
		bytes += len(data)
	}
	return bytes
}

func decodeAttachments(value any) ([]MessageAttachment, error) {
	if value == nil {
		return nil, nil
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var attachments []MessageAttachment
	if err := json.Unmarshal(raw, &attachments); err != nil {
		return nil, errors.New("attachments must be an array of attachment metadata")
	}
	if len(attachments) > 16 {
		return nil, errors.New("at most 16 queued attachments are supported")
	}
	seen := map[string]bool{}
	for _, att := range attachments {
		if !safeID.MatchString(att.AssetID) || att.Size < 0 || att.Size > 64<<20 || seen[att.AssetID] {
			return nil, errors.New("attachments require unique safe assetIds and sizes up to 64 MiB")
		}
		seen[att.AssetID] = true
	}
	return attachments, nil
}

func safeAttachmentFilename(name string) string {
	name = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || strings.ContainsRune(`/\:<>"|?*`, r) {
			return '_'
		}
		return r
	}, name)
	// Keep the complete component within common filesystem limits, including assetId.
	for len(name) > 160 {
		_, size := utf8.DecodeLastRuneInString(name)
		name = name[:len(name)-size]
	}
	name = strings.Trim(name, " .")
	if name == "" {
		return "attachment"
	}
	return name
}

func (r *Runtime) attachmentDirectory(sessionID string) (string, error) {
	if !safeID.MatchString(sessionID) {
		return "", errors.New("invalid attachment session identity")
	}
	return filepath.Join(r.store.path+".attachments", sessionID), nil
}

func (r *Runtime) stageAttachments(ctx context.Context, c Command, attachments []MessageAttachment) ([]PromptAttachment, error) {
	if len(attachments) == 0 {
		return nil, nil
	}
	dir, err := r.attachmentDirectory(c.SessionID)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	var out []PromptAttachment
	for _, att := range attachments {
		path := filepath.Join(dir, att.AssetID+"_"+safeAttachmentFilename(att.Name))
		info, err := os.Lstat(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if err == nil && !info.Mode().IsRegular() {
			return nil, errors.New("attachment destination must be a regular file")
		}
		if err == nil {
			if err := checkPrivateFile(path, info); err != nil {
				return nil, fmt.Errorf("attachment permissions: %w", err)
			}
		}
		if err != nil || info.Size() != att.Size {
			if err := r.client.DownloadCommandAttachment(ctx, c.ID, att.AssetID, path, att.Size); err != nil {
				return nil, err
			}
		}
		out = append(out, PromptAttachment{AssetID: att.AssetID, Name: att.Name, MediaType: att.MediaType, Size: att.Size, Path: path})
	}
	return out, nil
}

func decodeFileReferences(value any) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var refs []string
	if json.Unmarshal(raw, &refs) != nil || len(refs) > 4096 {
		return nil, errors.New("fileReferences must be a bounded array of paths")
	}
	for _, ref := range refs {
		if !validRelativeFileReference(ref) {
			return nil, errors.New("fileReferences require safe relative workspace paths")
		}
	}
	return refs, nil
}

func validRelativeFileReference(ref string) bool {
	if ref == "" || !utf8.ValidString(ref) || len([]rune(ref)) > 512 || strings.ContainsAny(ref, `\:`) || strings.ContainsFunc(ref, unicode.IsControl) {
		return false
	}
	for _, part := range strings.Split(ref, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

func codexAttachmentInput(cwd string, prompt PromptInput) []any {
	input := []any{map[string]any{"type": "text", "text": attachedText(prompt.Text, prompt.Attachments, false)}}
	for _, att := range prompt.Attachments {
		if imageAttachment(att.MediaType) {
			input = append(input, map[string]any{"type": "localImage", "path": att.Path})
		} else {
			input = append(input, map[string]any{"type": "mention", "name": att.Name, "path": att.Path})
		}
	}
	for _, rel := range prompt.FileReferences {
		if !validRelativeFileReference(rel) {
			continue
		}
		path, err := filepath.EvalSymlinks(filepath.Join(cwd, filepath.FromSlash(rel)))
		if err != nil || !probePath([]string{cwd}, path) {
			continue
		}
		input = append(input, map[string]any{"type": "mention", "name": rel, "path": path})
	}
	return input
}
