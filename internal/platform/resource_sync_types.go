package platform

// Resource sync is separate from native conversation capabilities. Only these
// public, file-based targets are accepted; commands cannot select native paths.
type HarnessSyncTarget struct {
	ID       string   `json:"id"`
	Label    string   `json:"label"`
	Scopes   []string `json:"scopes"`
	Kinds    []string `json:"kinds"`
	MaxBytes int      `json:"maxBytes"`
}

type HarnessSyncResult struct {
	Action          string              `json:"action"`
	Supported       bool                `json:"supported"`
	Targets         []HarnessSyncTarget `json:"targets,omitempty"`
	TargetID        string              `json:"targetId,omitempty"`
	Scope           string              `json:"scope,omitempty"`
	PathLabel       string              `json:"pathLabel,omitempty"`
	CurrentHash     string              `json:"currentHash,omitempty"`
	ContentHash     string              `json:"contentHash,omitempty"`
	ResultHash      string              `json:"resultHash,omitempty"`
	CanApply        bool                `json:"canApply,omitempty"`
	SafeToAutoApply bool                `json:"safeToAutoApply,omitempty"`
	Summary         string              `json:"summary,omitempty"`
	Diff            string              `json:"diff,omitempty"`
	Warnings        []string            `json:"warnings,omitempty"`
	AppliedHash     string              `json:"appliedHash,omitempty"`
	BackupID        string              `json:"backupId,omitempty"`
	RolledBack      bool                `json:"rolledBack,omitempty"`
}

type harnessSyncRequest struct {
	OperationID        string `json:"operationId"`
	Action             string `json:"action"`
	HarnessID          string `json:"harnessId"`
	TargetID           string `json:"targetId,omitempty"`
	Scope              string `json:"scope,omitempty"`
	ResourceKind       string `json:"resourceKind,omitempty"`
	ResourceName       string `json:"resourceName,omitempty"`
	Filename           string `json:"filename,omitempty"`
	Content            string `json:"content,omitempty"`
	ContentHash        string `json:"contentHash,omitempty"`
	ExpectedTargetHash string `json:"expectedTargetHash,omitempty"`
	SourceOperationID  string `json:"sourceOperationId,omitempty"`
	BackupID           string `json:"backupId,omitempty"`
}
