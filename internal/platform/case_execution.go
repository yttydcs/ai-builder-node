package platform

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

type caseExecution struct {
	CaseID     string `json:"caseId"`
	Attempt    int64  `json:"attempt"`
	LeaseEpoch int64  `json:"leaseEpoch"`
	NodeID     string `json:"nodeId"`
}

var caseNodeID = regexp.MustCompile("^[a-z][a-z0-9_-]{0,47}$")

func executionOf(c Command) (caseExecution, error) {
	var x caseExecution
	raw, ok := c.Payload["caseExecution"]
	if !ok {
		return x, nil
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return x, err
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if dec.Decode(&x) != nil || !safeID.MatchString(x.CaseID) || !strings.HasPrefix(x.CaseID, "case_") || !caseNodeID.MatchString(x.NodeID) || x.Attempt < 1 || x.LeaseEpoch < 1 || x.Attempt > 1<<53-1 || x.LeaseEpoch > 1<<53-1 {
		return x, errors.New("invalid caseExecution")
	}
	if id, ok := c.Payload["caseId"]; ok && id != x.CaseID {
		return x, errors.New("conflicting caseId")
	}
	return x, nil
}

type caseGitResult struct {
	ConflictFiles []string      `json:"conflictFiles,omitempty"`
	Execution     caseExecution `json:"caseExecution"`
	WorkspaceID   string        `json:"workspaceId"`
	Branch        string        `json:"branch"`
	Base          string        `json:"baseCommit,omitempty"`
	Head          string        `json:"headCommit"`
	Before        string        `json:"beforeHead,omitempty"`
	Child         string        `json:"childHead,omitempty"`
	Hash          string        `json:"diffSha256,omitempty"`
	Paths         []string      `json:"changedPaths"`
	Clean         bool          `json:"clean"`
}

func cleanHead(ctx context.Context, dir, branch string) (string, error) {
	name, err := runGit(ctx, dir, nil, nil, "symbolic-ref", "HEAD")
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(name) != "refs/heads/"+branch {
		return "", errors.New("unexpected Case branch")
	}
	status, err := runGit(ctx, dir, nil, nil, "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none")
	if err != nil {
		return "", err
	}
	if status != "" {
		return "", errors.New("Case worktree is dirty")
	}
	head, err := runGit(ctx, dir, nil, nil, "rev-parse", "--verify", "HEAD^{commit}")
	return strings.TrimSpace(head), err
}

func caseGitCommand(c Command) bool {
	return c.Type == "case_prepare" || c.Type == "case_merge" || c.Type == "git_diff" && c.Payload["caseExecution"] != nil
}

func (r *Runtime) caseGit(c Command) (caseGitResult, error) {
	r.gitMu.Lock()
	defer r.gitMu.Unlock()
	var out caseGitResult
	x, err := executionOf(c)
	if err != nil {
		return out, err
	}
	out.Execution = x
	out.WorkspaceID = stringValue(c.Payload, "workspaceId")
	if c.SessionID != "" || x.CaseID == "" || !safeID.MatchString(out.WorkspaceID) {
		return out, errors.New("invalid Case machine command")
	}
	if c.Type == "case_prepare" {
		err = payloadKeys(c.Payload, "caseExecution", "workspaceId", "cwd", "baseCommit", "worktreeDir", "worktreePath", "branch", "candidateCommit")
	} else {
		err = payloadKeys(c.Payload, "caseExecution", "workspaceId", "cwd", "baseCommit", "expectedHead", "candidateCommit")
	}
	if err != nil {
		return out, err
	}
	dir, err := AllowedDirectory(r.cfg.Roots, stringValue(c.Payload, "cwd"))
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(r.ctx, time.Minute)
	defer cancel()
	root, err := runGit(ctx, dir, nil, nil, "rev-parse", "--show-toplevel")
	if err != nil {
		return out, err
	}
	if filepath.Clean(strings.TrimSpace(root)) != filepath.Clean(dir) {
		return out, errors.New("expected repository root")
	}
	out.Branch = "aib/case-" + x.CaseID
	if c.Type == "case_prepare" {
		return r.prepareCase(ctx, dir, c.Payload, out)
	}
	head, err := cleanHead(ctx, dir, out.Branch)
	if err != nil {
		return out, err
	}
	candidate := stringValue(c.Payload, "candidateCommit")
	switch c.Type {
	case "case_merge":
		expected := stringValue(c.Payload, "expectedHead")
		if !caseCommit(expected) || !caseCommit(candidate) || candidate == expected {
			return out, errors.New("expected full distinct integration and child SHAs")
		}
		out.Before, out.Child = expected, candidate
		if head == expected {
			// Never merge a moving ref or a tag which merely resolves to a commit.
			kind, err := runGit(ctx, dir, nil, nil, "cat-file", "-t", candidate)
			if err != nil {
				return out, err
			}
			if strings.TrimSpace(kind) != "commit" {
				return out, errors.New("expected an accepted child commit")
			}
			if _, err = runGit(ctx, dir, nil, nil, "-c", "user.name=AI Builder", "-c", "user.email=integration@localhost", "merge", "--no-ff", "--no-edit", "--no-gpg-sign", "--no-autostash", candidate); err != nil {
				if _, pending := runGit(ctx, dir, nil, nil, "rev-parse", "-q", "--verify", "MERGE_HEAD"); pending == nil {
					names, listErr := runGit(ctx, dir, nil, nil, "diff", "--name-only", "--diff-filter=U", "-z", "--")
					_, abortErr := runGit(ctx, dir, nil, nil, "merge", "--abort")
					if abortErr != nil || listErr != nil || names == "" || !utf8.ValidString(names) {
						return out, errors.Join(err, listErr, abortErr)
					}
					out.ConflictFiles = strings.Split(strings.TrimSuffix(names, "\x00"), "\x00")
					slices.Sort(out.ConflictFiles)
					break
				}
				return out, err
			}
		}
		// Also reconciles a lost ACK, but only for this exact ordered pair.
		head, err = cleanHead(ctx, dir, out.Branch)
		if err != nil {
			return out, err
		}
		parents, err := runGit(ctx, dir, nil, nil, "show", "-s", "--format=%P", head)
		if err != nil {
			return out, err
		}
		if strings.TrimSpace(parents) != expected+" "+candidate {
			return out, errors.New("integration HEAD or accepted child changed")
		}
	case "git_diff":
		out.Base = stringValue(c.Payload, "baseCommit")
		if !caseCommit(out.Base) || candidate != "" && candidate != head {
			return out, errors.New("case baseline or candidate mismatch")
		}
		if _, err = runGit(ctx, dir, nil, nil, "merge-base", "--is-ancestor", out.Base, head); err != nil {
			return out, err
		}
		names, err := runGit(ctx, dir, nil, nil, "diff", "--no-ext-diff", "--no-textconv", "--no-renames", "--name-only", "-z", out.Base, head, "--")
		if err != nil {
			return out, err
		}
		if !utf8.ValidString(names) {
			return out, errors.New("invalid UTF-8 Git path")
		}
		out.Paths = []string{}
		if names != "" {
			out.Paths = strings.Split(strings.TrimSuffix(names, "\x00"), "\x00")
			slices.Sort(out.Paths)
		}
		patch, err := runGit(ctx, dir, nil, nil, "diff", "--binary", "--full-index", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", out.Base, head, "--")
		if err != nil {
			return out, err
		}
		out.Hash = fmt.Sprintf("%x", sha256.Sum256([]byte(patch)))
	default:
		return out, errors.New("unknown Case Git action")
	}
	current, err := cleanHead(ctx, dir, out.Branch)
	if err != nil {
		return out, err
	}
	if current != head {
		return out, errors.New("HEAD changed during observation")
	}
	out.Head, out.Clean = head, true
	return out, nil
}

func (r *Runtime) prepareCase(ctx context.Context, origin string, payload map[string]any, out caseGitResult) (caseGitResult, error) {
	container := filepath.Join(origin, ".aib-worktrees")
	target := filepath.Join(container, out.Execution.CaseID)
	// The controller also sends worktreePath and the expected branch.
	if branch, ok := payload["branch"]; ok && branch != out.Branch {
		return out, errors.New("unexpected Case branch")
	}
	if candidate, ok := payload["candidateCommit"]; ok && candidate != "" {
		return out, errors.New("case_prepare cannot specify a candidateCommit")
	}
	v, specified := payload["worktreeDir"]
	if path, ok := payload["worktreePath"]; ok {
		if specified {
			return out, errors.New("specify only one of worktreeDir and worktreePath")
		}
		v, specified = path, true
	}
	if specified {
		path, ok := v.(string)
		if !ok || !filepath.IsAbs(path) {
			return out, errors.New("worktreeDir must be an absolute path")
		}
		target = filepath.Clean(path)
	}
	if rel, ok := pathWithin(container, target); !ok || rel == "." {
		return out, errors.New("worktreeDir must be strictly inside .aib-worktrees")
	}
	if err := syncCheckPath(target); err != nil {
		return out, fmt.Errorf("unsafe worktreeDir: %w", err)
	}
	ref := "HEAD"
	if v, ok := payload["baseCommit"]; ok && v != "" {
		sha, ok := v.(string)
		if !ok || !caseCommit(sha) {
			return out, errors.New("baseCommit must be a full commit SHA")
		}
		ref = sha
	}
	base, err := runGit(ctx, origin, nil, nil, "rev-parse", "--verify", ref+"^{commit}")
	if err != nil {
		return out, err
	}
	out.Base = strings.TrimSpace(base)
	if ref != "HEAD" && !strings.EqualFold(ref, out.Base) {
		return out, errors.New("baseCommit must identify a commit directly")
	}
	if err = r.excludeGitPath(ctx, origin, ".aib-worktrees/"); err != nil {
		return out, err
	}
	if _, err = os.Lstat(target); errors.Is(err, os.ErrNotExist) {
		if _, err = r.gitDirectory(filepath.Dir(target)); err != nil {
			return out, err
		}
		if _, err = runGit(ctx, origin, nil, nil, "worktree", "add", "-b", out.Branch, target, out.Base); err != nil {
			return out, err
		}
	} else if err != nil {
		return out, err
	} else {
		// A matching branch name in an unrelated nested repository is not a retry.
		list, err := runGit(ctx, origin, nil, nil, "worktree", "list", "--porcelain", "-z")
		if err != nil {
			return out, err
		}
		if !slices.Contains(strings.Split(list, "\x00"), "worktree "+filepath.ToSlash(target)) {
			return out, errors.New("worktreeDir is not a registered worktree of the origin")
		}
	}
	dir, err := AllowedDirectory(r.cfg.Roots, target)
	if err != nil {
		return out, err
	}
	out.Head, err = cleanHead(ctx, dir, out.Branch)
	if err != nil {
		return out, err
	}
	if out.Base != out.Head {
		if _, err = runGit(ctx, dir, nil, nil, "merge-base", "--is-ancestor", out.Base, out.Head); err != nil {
			return out, fmt.Errorf("Case worktree does not descend from baseCommit: %w", err)
		}
	}
	out.Clean = true
	return out, nil
}

type caseMergeBackResult struct {
	Merged          bool   `json:"merged"`
	AlreadyMerged   bool   `json:"alreadyMerged"`
	WorkspaceID     string `json:"workspaceId"`
	CaseID          string `json:"caseId"`
	Branch          string `json:"branch"`
	TargetBranch    string `json:"targetBranch"`
	BeforeHead      string `json:"beforeHead"`
	HeadCommit      string `json:"headCommit"`
	CandidateCommit string `json:"candidateCommit"`
	Strategy        string `json:"strategy"`
}

func (r *Runtime) runCaseMergeBack(c Command) map[string]any {
	baseCtx := r.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(baseCtx, 90*time.Second)
	defer cancel()
	r.gitMu.Lock()
	defer r.gitMu.Unlock()
	data, err := r.caseMergeBack(ctx, c)
	if err == nil {
		encoded, encodeErr := json.Marshal(data)
		if encodeErr != nil {
			err = encodeErr
		} else {
			return map[string]any{"ok": true, "workspaceResult": json.RawMessage(encoded)}
		}
	}
	result := map[string]any{"ok": false, "error": shortText(err.Error(), 2048)}
	var failure *workspaceFailure
	if errors.As(err, &failure) {
		result["workspaceResult"] = map[string]any{"code": failure.Code, "details": failure.Details}
	}
	return result
}

func (r *Runtime) caseMergeBack(ctx context.Context, c Command) (caseMergeBackResult, error) {
	var out caseMergeBackResult
	if c.Type != "case_merge_back" || c.SessionID != "" {
		return out, errors.New("invalid case_merge_back command")
	}
	if err := payloadKeys(c.Payload, "caseId", "workspaceId", "cwd", "branch", "candidateCommit", "strategy"); err != nil {
		return out, err
	}
	caseID := stringValue(c.Payload, "caseId")
	if !safeID.MatchString(caseID) || !strings.HasPrefix(caseID, "case_") {
		return out, errors.New("invalid caseId")
	}
	workspaceID := stringValue(c.Payload, "workspaceId")
	if !safeID.MatchString(workspaceID) {
		return out, errors.New("invalid workspaceId")
	}
	branch := stringValue(c.Payload, "branch")
	if branch != "aib/case-"+caseID {
		return out, errors.New("unexpected Case branch")
	}
	candidate := stringValue(c.Payload, "candidateCommit")
	if !caseCommit(candidate) {
		return out, errors.New("candidateCommit must be a full commit SHA")
	}
	strategy := ""
	if raw, exists := c.Payload["strategy"]; exists {
		s, ok := raw.(string)
		if !ok {
			return out, errors.New("strategy must be a string")
		}
		if s != "" && s != "ff" && s != "merge" {
			return out, errors.New("invalid merge strategy")
		}
		strategy = s
	}
	dir, err := AllowedDirectory(r.cfg.Roots, stringValue(c.Payload, "cwd"))
	if err != nil {
		return out, err
	}
	root, err := runGit(ctx, dir, nil, nil, "rev-parse", "--show-toplevel")
	if err != nil {
		return out, err
	}
	resolvedRoot, err := canonicalDirectory(strings.TrimSpace(root))
	if err != nil {
		return out, err
	}
	if !sameDirectory(resolvedRoot, dir) {
		return out, errors.New("expected repository root")
	}
	status, err := runGit(ctx, dir, nil, nil, "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none")
	if err != nil {
		return out, err
	}
	inProgress, err := workspaceGitInProgress(ctx, dir)
	if err != nil {
		return out, err
	}
	if status != "" || inProgress {
		return out, &workspaceFailure{
			Code:    "ORIGIN_DIRTY",
			Message: "目标工作区存在未提交改动，请先清理或暂存后再合回",
		}
	}
	kind, err := runGit(ctx, dir, nil, nil, "cat-file", "-t", candidate)
	if err != nil {
		return out, err
	}
	if strings.TrimSpace(kind) != "commit" {
		return out, errors.New("candidateCommit must identify a commit")
	}
	beforeHeadRaw, err := runGit(ctx, dir, nil, nil, "rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		return out, err
	}
	beforeHead := strings.TrimSpace(beforeHeadRaw)
	targetBranch := "HEAD"
	if sym, symErr := runGit(ctx, dir, nil, nil, "symbolic-ref", "--short", "HEAD"); symErr == nil && strings.TrimSpace(sym) != "" {
		targetBranch = strings.TrimSpace(sym)
	}
	if _, ancestorErr := runGit(ctx, dir, nil, nil, "merge-base", "--is-ancestor", candidate, beforeHead); ancestorErr == nil {
		return caseMergeBackResult{
			Merged:          true,
			AlreadyMerged:   true,
			WorkspaceID:     workspaceID,
			CaseID:          caseID,
			Branch:          branch,
			TargetBranch:    targetBranch,
			BeforeHead:      beforeHead,
			HeadCommit:      beforeHead,
			CandidateCommit: candidate,
			Strategy:        "already_merged",
		}, nil
	} else {
		var exit interface{ ExitCode() int }
		if !errors.As(ancestorErr, &exit) || exit.ExitCode() != 1 {
			return out, ancestorErr
		}
	}
	mergeArgs := []string{"-c", "user.name=AI Builder", "-c", "user.email=integration@localhost", "merge", "--no-edit", "--no-gpg-sign", "--no-autostash"}
	if strategy == "merge" {
		mergeArgs = append(mergeArgs, "--no-ff")
	}
	mergeArgs = append(mergeArgs, candidate)
	if _, mergeErr := runGit(ctx, dir, nil, nil, mergeArgs...); mergeErr != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cleanupCancel()
		if _, pending := runGit(cleanupCtx, dir, nil, nil, "rev-parse", "-q", "--verify", "MERGE_HEAD"); pending == nil {
			names, listErr := runGit(cleanupCtx, dir, nil, nil, "diff", "--name-only", "--diff-filter=U", "-z", "--")
			_, abortErr := runGit(cleanupCtx, dir, nil, nil, "merge", "--abort")
			if abortErr != nil || listErr != nil || !utf8.ValidString(names) {
				var utf8Err error
				if !utf8.ValidString(names) {
					utf8Err = errors.New("invalid UTF-8 Git path")
				}
				return out, errors.Join(mergeErr, listErr, abortErr, utf8Err)
			}
			conflictFiles := []string{}
			if names != "" {
				conflictFiles = strings.Split(strings.TrimSuffix(names, "\x00"), "\x00")
				slices.Sort(conflictFiles)
			}
			return out, &workspaceFailure{
				Code:    "MERGE_CONFLICT",
				Message: "合回目标工作区时发生代码冲突，请结合上下文解决冲突后重试",
				Details: map[string]any{
					"conflictFiles":   conflictFiles,
					"branch":          branch,
					"targetBranch":    targetBranch,
					"beforeHead":      beforeHead,
					"candidateCommit": candidate,
				},
			}
		}
		return out, mergeErr
	}
	status, err = runGit(ctx, dir, nil, nil, "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none")
	if err != nil {
		return out, err
	}
	if status != "" {
		return out, errors.New("target worktree is dirty after merge")
	}
	headCommitRaw, err := runGit(ctx, dir, nil, nil, "rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		return out, err
	}
	headCommit := strings.TrimSpace(headCommitRaw)
	usedStrategy := "merge"
	if strings.EqualFold(headCommit, candidate) {
		usedStrategy = "ff"
	}
	return caseMergeBackResult{
		Merged:          true,
		AlreadyMerged:   false,
		WorkspaceID:     workspaceID,
		CaseID:          caseID,
		Branch:          branch,
		TargetBranch:    targetBranch,
		BeforeHead:      beforeHead,
		HeadCommit:      headCommit,
		CandidateCommit: candidate,
		Strategy:        usedStrategy,
	}, nil
}
