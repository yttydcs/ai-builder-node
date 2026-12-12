package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

func caseCommit(ref string) bool {
	if len(ref) != 40 && len(ref) != 64 {
		return false
	}
	for _, ch := range ref {
		if !strings.ContainsRune("0123456789abcdefABCDEF", ch) {
			return false
		}
	}
	return true
}

func caseWorktreeRef(ref string) bool {
	if caseCommit(ref) {
		return true
	}
	branch := strings.TrimPrefix(ref, "refs/heads/")
	return branch != "" && len(branch) <= 256 && !strings.HasPrefix(branch, "-") &&
		!strings.Contains(branch, "..") && !strings.ContainsAny(branch, " ~^:?*[\\\x00\r\n\t")
}

func commandCaseID(c Command) (string, error) {
	if _, present := c.Payload["caseExecution"]; present {
		x, err := executionOf(c)
		return x.CaseID, err
	}
	raw, ok := c.Payload["caseId"]
	if !ok {
		return "", nil
	}
	id, ok := raw.(string)
	if !ok || !safeID.MatchString(id) || !strings.HasPrefix(id, "case_") {
		return "", errors.New("invalid caseId")
	}
	return id, nil
}

func (r *Runtime) caseGitDiff(c Command) (GitDiff, error) {
	result := GitDiff{Files: []GitDiffFile{}, BaselineChanges: &[]string{}, ReportedBaselineFiles: &[]string{}}
	if err := payloadKeys(c.Payload, "cwd", "caseBases", "candidateCommit", "candidateBranch", "reportedPaths"); err != nil {
		return result, err
	}
	var input struct {
		Cwd             string            `json:"cwd"`
		CaseBases       map[string]string `json:"caseBases"`
		CandidateCommit string            `json:"candidateCommit"`
		CandidateBranch string            `json:"candidateBranch"`
		ReportedPaths   []string          `json:"reportedPaths"`
	}
	raw, err := json.Marshal(c.Payload)
	if err != nil {
		return result, err
	}
	if err = json.Unmarshal(raw, &input); err != nil {
		return result, err
	}
	if len(input.CaseBases) == 0 || len(input.CaseBases) > 64 || len(input.ReportedPaths) > 4096 ||
		input.CandidateCommit != "" && !caseCommit(input.CandidateCommit) ||
		input.CandidateBranch != "" && !caseWorktreeRef("refs/heads/"+input.CandidateBranch) {
		return result, errors.New("invalid case Git comparison")
	}
	for _, base := range input.CaseBases {
		if !caseCommit(base) {
			return result, errors.New("invalid case Git baseline")
		}
	}
	cwd, err := AllowedDirectory(r.cfg.Roots, input.Cwd)
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(r.ctx, 9*time.Second)
	defer cancel()
	repos, err := r.gitRepos(ctx, cwd)
	if err != nil {
		return result, err
	}
	if len(repos) == 0 || len(repos) != len(input.CaseBases) {
		return result, errors.New("the case baseline does not cover every worktree repository")
	}
	for _, repo := range repos {
		rel, err := filepath.Rel(cwd, repo)
		if err != nil {
			return result, err
		}
		base := input.CaseBases[filepath.ToSlash(rel)]
		if base == "" {
			return result, errors.New("missing pinned case repository baseline")
		}
		dir := filepath.ToSlash(rel)
		if dir == "." {
			dir = ""
		}

		diffs := [][]string{{base}}
		ref := ""
		if input.CandidateCommit != "" && (rel == "." || len(repos) == 1) {
			ref = input.CandidateCommit
		} else if input.CandidateBranch != "" {
			ref = "refs/heads/" + input.CandidateBranch
		}
		if ref != "" {
			candidate, err := runGit(ctx, repo, nil, nil, "rev-parse", "--verify", ref+"^{commit}")
			if err != nil {
				return result, err
			}
			candidate = strings.TrimSpace(candidate)
			diffs = append(diffs, []string{base, candidate})
			if rel == "." || len(repos) == 1 {
				result.CandidateCommit = candidate
			}
		}
		changed := map[string]bool{}
		for _, refs := range diffs {
			args := append([]string{"diff", "--no-ext-diff", "--no-textconv", "--no-renames", "--diff-filter=DMTUXB", "--name-only", "-z"}, refs...)
			names, err := runGit(ctx, repo, nil, nil, append(args, "--")...)
			if err != nil {
				return result, err
			}
			for _, name := range strings.Split(names, "\x00") {
				full := filepath.ToSlash(filepath.Join(dir, name))
				if name != "" && !changed[full] {
					*result.BaselineChanges = append(*result.BaselineChanges, full)
					changed[full] = true
				}
			}
		}
		// Query only reported paths. Added tests are absent from the baseline
		// and do not prevent acceptance, even when their names match judgePaths.
		prefix := ""
		if dir != "" {
			prefix = dir + "/"
		}
		for _, file := range input.ReportedPaths {
			if !strings.HasPrefix(file, prefix) {
				continue
			}
			name := strings.TrimPrefix(file, prefix)
			if name == "" || len(name) > 4096 || strings.ContainsAny(name, "\x00\r\n") {
				return result, errors.New("invalid reported judge path")
			}
			hits, err := runGit(ctx, repo, nil, nil, "ls-tree", "-r", "--name-only", "-z", base, "--", name)
			if err != nil {
				return result, err
			}
			for _, hit := range strings.Split(hits, "\x00") {
				if hit == name {
					*result.ReportedBaselineFiles = append(*result.ReportedBaselineFiles, file)
					break
				}
			}
		}
	}
	if len(*result.BaselineChanges) > 10000 {
		return result, fmt.Errorf("case Git comparison exceeds 10000 changed baseline paths")
	}
	result.Cwd, result.IsGitRepo = cwd, true
	return result, nil
}
