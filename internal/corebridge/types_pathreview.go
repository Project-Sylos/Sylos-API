package corebridge

import (
	"fmt"

	"github.com/Project-Sylos/Migration-Engine/pkg/filter"
)

// ListChildrenDiffsRequest represents a request to list children diffs from migration database
type ListChildrenDiffsRequest struct {
	MigrationID string
	Path        string      // Optional, defaults to "/"
	Offset      int         // Pagination offset (default: 0); ignored when using keyset (AfterPath set)
	Limit       int         // Pagination limit (default: 100, max: 1000)
	AfterPath   string      // Keyset cursor: return children with path > AfterPath (empty = first page)
	FoldersOnly bool        // If true, only return folders and apply limit to folders only
	Sort        *SortOption `json:"sort,omitempty"` // Sort options (field and direction); keyset uses path order
	// IncludeDestinationOnly when false hides destination-only rows. Nil means include.
	IncludeDestinationOnly *bool `json:"includeDestinationOnly,omitempty"`
	// Side: ""|"both" merged, "src", "dst" for dual-tree panes.
	Side string `json:"side,omitempty"`
}

// RuleExclusion attributes a path review node to a filter rule exclusion.
type RuleExclusion struct {
	RuleID          string `json:"ruleId"`
	Label           string `json:"label"`
	EvalPhase       string `json:"evalPhase,omitempty"`
	ExclusionSource string `json:"exclusionSource,omitempty"`
	ApplicationID   string `json:"applicationId,omitempty"`
}

// PathNodeItem represents a single node (from either SRC or DST) with its metadata
type PathNodeItem struct {
	Queue        string `json:"queue"` // "SRC" or "DST"
	Id           string `json:"id"`
	ParentId     string `json:"parentId,omitempty"`
	ParentPath   string `json:"parentPath,omitempty"`
	Name         string `json:"name"`
	LocationPath string `json:"locationPath"`
	// DisplayPath is the friendly name path for UI; LocationPath remains id_path for tree nav.
	DisplayPath     string `json:"displayPath,omitempty"`
	LastUpdated     string `json:"lastUpdated,omitempty"`
	DepthLevel      int    `json:"depthLevel"`
	Type            string `json:"type"`
	Size            int64  `json:"size,omitempty"` // file bytes, or folder identity child size
	TraversalStatus string `json:"traversalStatus"`
	CopyStatus      string `json:"copyStatus,omitempty"`
	DeleteStatus    string `json:"deleteStatus,omitempty"` // pending_explicit, pending_inherited, skipped, deleted, failed
	// CopyRetryMarked reports a copy-pending node queued for retry from a
	// previous copy failure (provenance only; renders as plain pending).
	CopyRetryMarked bool `json:"copyRetryMarked,omitempty"`
	// CopyExcludedFromFailed reports a copy-excluded node whose exclusion
	// started from a retry-marked failure; unexcluding restores failed.
	CopyExcludedFromFailed bool `json:"copyExcludedFromFailed,omitempty"`
	// TraversalAckFromFailed reports traversal excluded from acknowledging a failure.
	TraversalAckFromFailed bool `json:"traversalAckFromFailed,omitempty"`
	// CopyForceReplaceMarked reports pending prefer-source overwrite from already_existed.
	CopyForceReplaceMarked bool           `json:"copyForceReplaceMarked,omitempty"`
	FailureLogID           string         `json:"failureLogId,omitempty"`
	FailureMessage         string         `json:"failureMessage,omitempty"`
	RuleExclusion          *RuleExclusion `json:"ruleExclusion,omitempty"`
}

// PathNodes represents the src and dst nodes for a given path
type PathNodes struct {
	Src *PathNodeItem `json:"src,omitempty"`
	Dst *PathNodeItem `json:"dst,omitempty"`
	// ResolvedDstName is the accepted/committed destination basename when it differs from the source name.
	ResolvedDstName string `json:"resolvedDstName,omitempty"`
	// PathDstAction is gpl dst_action when accepted (rename; legacy merge rows may still appear).
	PathDstAction string `json:"pathDstAction,omitempty"`
}

type FileSizeStats struct {
	Src      int64 `json:"src"`
	Dst      int64 `json:"dst"`
	Selected int64 `json:"selected"`
}

// PrepareSourceCleanupRequest selects SRC nodes to remove from source after copy.
// Pass nodeIds to keep pending, or deselectedNodeIds to skip those (default: all successful copies are selected).
type PrepareSourceCleanupRequest struct {
	NodeIDs           []string `json:"nodeIds,omitempty"`
	DeselectedNodeIDs []string `json:"deselectedNodeIds,omitempty"`
}

// PathReviewStats is the phase-aware path review stats from the engine (GetPathReviewStatsForView). Returned as JSON for GET /migrations/{id}/stats.
// PendingCount is omitted when the review view has no Pending column (Discover / delete results).
type PathReviewStats struct {
	PendingCount        *int          `json:"pendingCount,omitempty"`
	FailedCount         int           `json:"failedCount"`
	ExcludedCount       int           `json:"excludedCount"`
	PendingRetriesCount int           `json:"pendingRetriesCount"`
	SuccessfulCount     int           `json:"successfulCount"`
	FoldersCount        int           `json:"foldersCount"`
	FilesCount          int           `json:"filesCount"`
	FoldersRatio        float64       `json:"foldersRatio"`
	FilesRatio          float64       `json:"filesRatio"`
	TotalFileSize       FileSizeStats `json:"totalFileSize"`
}

// ListChildrenDiffsResponse wraps the diff result with pagination metadata
type ListChildrenDiffsResponse struct {
	Items      map[string]PathNodes `json:"items"`               // path -> {src?: {...}, dst?: {...}}
	ItemOrder  []string             `json:"itemOrder,omitempty"` // paths in engine/SQL order; use when present — JSON object keys are sorted by path, not by sort
	Pagination PaginationInfo       `json:"pagination"`
}

// DiffsStatsResponse is returned by the separate diffs stats endpoint (total and folder/file counts for a path).
type DiffsStatsResponse struct {
	Total        int `json:"total"`
	TotalFolders int `json:"totalFolders"`
	TotalFiles   int `json:"totalFiles"`
	// Truncated means Total is a lower bound (count stopped early, e.g. query deadline).
	Truncated bool `json:"truncated,omitempty"`
}

// ReviewOpsResponse is returned by GET .../review-ops (in-flight path-review writers).
type ReviewOpsResponse struct {
	BulkMutationInProgress bool `json:"bulkMutationInProgress"`
}

// ExclusionRequest represents a request to exclude/unexclude nodes
type ExclusionRequest struct {
	NodeIDs       []string       `json:"nodeIDs,omitempty"` // Array of node IDs to exclude/unexclude
	All           bool           `json:"all,omitempty"`     // If true, mark all matching items
	Search        *SearchRequest `json:"search,omitempty"`
	ExceptNodeIDs []string       `json:"except,omitempty"`
	Filter        *struct {
		Status string `json:"status,omitempty"` // Optional status filter (e.g., "failed")
	} `json:"filter,omitempty"`
}

// ExclusionResponse represents the response from exclude/unexclude operations.
// AffectedCount and Deltas come from the engine's PathReviewActionResult so the UI can update local stats without refetching.
// Delta keys (traversal only): traversalPending, traversalFailed, excluded. Apply to the phase's pending/failed/excluded counts.
type ExclusionResponse struct {
	Success          bool              `json:"success"`
	Error            string            `json:"error,omitempty"`
	TaskID           string            `json:"taskID,omitempty"` // Background task ID for bulk operations
	AffectedCount    int64             `json:"affectedCount"`
	UnchangedCount   int64             `json:"unchangedCount,omitempty"`
	UnchangedReasons []BulkReasonGroup `json:"unchangedReasons,omitempty"`
	Deltas           map[string]int64  `json:"deltas"` // Engine keys: traversalPending, traversalFailed, excluded
}

// BulkReasonGroup summarizes why some selected nodes did not change.
type BulkReasonGroup struct {
	Reason string `json:"reason"`
	Count  int    `json:"count"`
}

// SweepConfigRequest represents the configuration for exclusion or retry sweeps
type SweepConfigRequest struct {
	WorkerCount        int    `json:"workerCount,omitempty"`
	MaxRetries         int    `json:"maxRetries,omitempty"`
	MaxKnownDepth      int    `json:"maxKnownDepth,omitempty"`
	LogAddress         string `json:"logAddress,omitempty"`
	LogLevel           string `json:"logLevel,omitempty"`
	SkipListener       *bool  `json:"skipListener,omitempty"`
	StartupDelaySec    int    `json:"startupDelaySeconds,omitempty"`
	ProgressTickMillis int `json:"progressTickMillis,omitempty"`
	// Refold recomputes all folder sizes from the catalog during finalize retry (no re-traversal).
	Refold bool `json:"refold,omitempty"`
}

// SweepResponse represents the response from triggering a sweep
type SweepResponse struct {
	Success        bool   `json:"success"`
	Message        string `json:"message,omitempty"`
	Error          string `json:"error,omitempty"`
	AlreadyRunning bool   `json:"alreadyRunning,omitempty"`
	// FsHealth is set when resume/retry was blocked by a failed FS health probe.
	FsHealth *FSHealthReport `json:"fsHealth,omitempty"`
}

// PendingWorkResponse represents the response for checking pending work
type PendingWorkResponse struct {
	HasPendingRetries    bool `json:"hasPendingRetries"`    // True if PathReview pendingRetriesCount > 0
	HasPathReviewChanges bool `json:"hasPathReviewChanges"` // True if user made changes (exclusions/retries) since last sweep completion
	PendingRetriesCount  int  `json:"pendingRetriesCount"`  // Same O(1) counter as GET /stats pendingRetriesCount
}

// MarkRetryRequest represents a request to mark nodes for retry
type MarkRetryRequest struct {
	NodeIDs      []string `json:"nodeIDs,omitempty"`      // Array of node IDs to mark for retry
	All          bool     `json:"all,omitempty"`          // If true, mark all failed items
	MarkAsFailed bool     `json:"markAsFailed,omitempty"` // If true, mark nodes as failed instead of retry
	// Kind selects discovery | copy | delete. Empty means infer from migration phase.
	Kind string `json:"kind,omitempty"`
}

// NodeStatusRequest sets one node's review-axis status (failed / pending / excluded).
type NodeStatusRequest struct {
	// Axis is discovery | copy | delete.
	Axis string `json:"axis"`
	// Status is failed | pending | excluded.
	Status string `json:"status"`
}

// MarkRetryResponse represents the response from marking/unmarking a node for retry.
// AffectedCount and Deltas come from the engine's PathReviewActionResult so the UI can update local stats without refetching.
// Delta keys depend on action:
//   - Discovery retry (mark/unmark for retry discovery): traversalPending, traversalFailed, pendingRetries; plus folders, files, excluded, sizeDst when DST descendants removed.
//   - Copy retry (mark/unmark for retry copy): copyPending, copyFailed.
//   - Retry all failed: traversalFailed, traversalPending.
//
// UI should apply traversal keys to traversal review counters and copy keys to copy review counters.
type MarkRetryResponse struct {
	Success          bool              `json:"success"`
	Error            string            `json:"error,omitempty"`
	TaskID           string            `json:"taskID,omitempty"` // Background task ID for 'all' operations
	AffectedCount    int64             `json:"affectedCount"`
	UnchangedCount   int64             `json:"unchangedCount,omitempty"`
	UnchangedReasons []BulkReasonGroup `json:"unchangedReasons,omitempty"`
	Deltas           map[string]int64  `json:"deltas"` // Engine keys above; only keys that changed are present
}

// SearchCondition represents a single search condition
type SearchCondition struct {
	Field    string `json:"field"`              // Field to search: "name", "path", "type", "depth", "size", "traversalStatus", "copyStatus"
	Operator string `json:"operator,omitempty"` // Operator: "equals", "contains", "gt", "gte", "lt", "lte" (ignored for "name" and "path" - always uses contains)
	Value    any    `json:"value"`              // Value to compare against
}

// SearchRequest represents a request to search path review items.
// Empty (unfiltered) search is allowed; the UI warns on very large migrations.
type SearchRequest struct {
	Conditions       []SearchCondition `json:"conditions,omitempty"`       // Search conditions
	Sort             *SortOption       `json:"sort,omitempty"`             // Sort options (field and direction)
	StatusSearchType string            `json:"statusSearchType,omitempty"` // Which status type(s) to search by: "traversal", "copy", or "both" (default: "both")
	// UnderPath scopes search to a folder and descendants (id_path prefix). Empty or "/" = global.
	UnderPath string `json:"underPath,omitempty"`
	// AfterPath / AfterID are keyset cursors (path ASC, id ASC). When set, offset is ignored for filtering.
	AfterPath string `json:"afterPath,omitempty"`
	AfterID   string `json:"afterId,omitempty"`
	// IncludeDestinationOnly when false hides destination-only rows. Nil means include.
	// Explicitly false counts as a search filter (matches engine ExcludeDestinationOnly).
	IncludeDestinationOnly *bool `json:"includeDestinationOnly,omitempty"`
	// Side: ""|"both" merged, "src", "dst" for dual-list search.
	Side string `json:"side,omitempty"`
	// Ruleset is an optional filter-rules predicate compiled to SQL and ANDed into search.
	Ruleset *filter.Ruleset `json:"ruleset,omitempty"`
}

// SortOption represents sorting options for search results
type SortOption struct {
	Field     string `json:"field"`               // Field to sort by: "name", "path", "depth", "size", "type", "traversalStatus", etc.
	Direction string `json:"direction,omitempty"` // Sort direction: "asc" or "desc" (default: "asc")
}

// Path issue API error codes (user-facing titles elsewhere; codes stay stable for clients).
const (
	ErrCodePathIssuesRemaining = "PATH_ISSUES_REMAINING"
	ErrCodePathValidation      = "PATH_VALIDATION_FAILED"
)

// PathIssue is one destination-name finding for review.
type PathIssue struct {
	NodeID       string             `json:"nodeId"`
	Path         string             `json:"path"`
	Name         string             `json:"name"`
	ProposedPath string             `json:"proposedPath"`
	Status       string             `json:"status"`
	Category     string             `json:"category,omitempty"`
	Summary      string             `json:"summary,omitempty"`
	EventTime    int64              `json:"eventTime,omitempty"`
	Messages     []PathIssueMessage `json:"messages,omitempty"`
	// Ignored is true when the warning is dismissed (original name kept).
	Ignored bool `json:"ignored,omitempty"`
	// DstAction is rename when accepted (legacy merge may still appear); empty for open issues.
	DstAction string `json:"dstAction,omitempty"`
	// CollisionSibling is the colliding destination basename when status is manual_review.
	CollisionSibling string `json:"collisionSibling,omitempty"`
	// SuggestedUniqueName is a free sibling basename for Accept unique (e.g. "Reports (1)").
	SuggestedUniqueName string `json:"suggestedUniqueName,omitempty"`
}

// PathIssueMessage is a short user-facing validation finding.
type PathIssueMessage struct {
	Category string `json:"category,omitempty"`
	Message  string `json:"message"`
	// Detail is a GPL structured attribute (e.g. InvalidChar: forbidden runes found).
	Detail  string `json:"detail,omitempty"`
	DocsURL string `json:"docsURL,omitempty"`
}

// ValidatePathProposalRequest is the body for dry-run destination name checks.
type ValidatePathProposalRequest struct {
	NodeID       string `json:"nodeId"`
	ProposedPath string `json:"proposedPath"`
}

// ValidatePathProposalResponse is the dry-run result with friendly messages.
type ValidatePathProposalResponse struct {
	Valid             bool               `json:"valid"`
	Messages          []PathIssueMessage `json:"messages,omitempty"`
	PathChecksEnabled bool               `json:"pathChecksEnabled"`
}

// RemapPathRequest is the body for manual destination rename.
type RemapPathRequest struct {
	ProposedPath        string `json:"proposedPath"`
	ForceSkipValidation bool   `json:"forceSkipValidation,omitempty"`
}

// AcceptPathRequest is the body for accepting a suggested destination name.
type AcceptPathRequest struct {
	ProposedPath string `json:"proposedPath,omitempty"`
}

// PathIssuesListResponse is GET /path-issues.
type PathIssuesListResponse struct {
	Issues            []PathIssue `json:"issues"`
	Count             int         `json:"count"`
	PathChecksEnabled bool        `json:"pathChecksEnabled"`
}

// PathRenameProgressResponse is live cascade progress for Path Review Accept/remap.
type PathRenameProgressResponse struct {
	Active      bool   `json:"active"`
	Phase       string `json:"phase,omitempty"`
	Done        int64  `json:"done"`
	Total       int64  `json:"total"`
	NodeID      string `json:"nodeId,omitempty"`
	Message     string `json:"message,omitempty"`
	CanSoftStop bool   `json:"canSoftStop"`
	CanHardStop bool   `json:"canHardStop"`
}

// PathIssuesMutationResponse is returned after accept / remap / accept-all / ignore.
type PathIssuesMutationResponse struct {
	Success           bool        `json:"success"`
	Accepted          int         `json:"accepted,omitempty"`
	Ignored           int         `json:"ignored,omitempty"`
	Issues            []PathIssue `json:"issues,omitempty"`
	Count             int         `json:"count"`
	Message           string      `json:"message,omitempty"`
	PathChecksEnabled bool        `json:"pathChecksEnabled"`
}

// PathCascadeFolderCollision is one nested folder (or cleaned-name) conflict from cascade preview.
type PathCascadeFolderCollision struct {
	SrcID   string `json:"srcId"`
	SrcName string `json:"srcName"`
	SrcPath string `json:"srcPath,omitempty"`
	DstID   string `json:"dstId,omitempty"`
	DstName string `json:"dstName"`
	DstPath string `json:"dstPath,omitempty"`
}

// PathCascadeFileOverwrite is one exact-name file pair with mtime default winner.
type PathCascadeFileOverwrite struct {
	SrcID         string `json:"srcId"`
	SrcName       string `json:"srcName"`
	SrcPath       string `json:"srcPath,omitempty"`
	SrcSize       int64  `json:"srcSize,omitempty"`
	SrcMTime      string `json:"srcMTime,omitempty"`
	DstID         string `json:"dstId"`
	DstName       string `json:"dstName"`
	DstPath       string `json:"dstPath,omitempty"`
	DstSize       int64  `json:"dstSize,omitempty"`
	DstMTime      string `json:"dstMTime,omitempty"`
	DefaultWinner string `json:"defaultWinner"`
}

// PreviewPathCascadeRequest is the body for cascade dry-run.
type PreviewPathCascadeRequest struct {
	Action       string `json:"action"`
	ProposedName string `json:"proposedName,omitempty"`
}

// PathResolutionCascadePreview is POST .../path-issues/{nodeID}/preview-cascade.
type PathResolutionCascadePreview struct {
	Action               string                       `json:"action"`
	SrcFolderID          string                       `json:"srcFolderId"`
	DstFolderID          string                       `json:"dstFolderId,omitempty"`
	FolderCollisionCount int                          `json:"folderCollisionCount"`
	FileOverwriteCount   int                          `json:"fileOverwriteCount"`
	FolderCollisions     []PathCascadeFolderCollision `json:"folderCollisions,omitempty"`
	FileOverwrites       []PathCascadeFileOverwrite   `json:"fileOverwrites,omitempty"`
	DstSubtreeListed     bool                         `json:"dstSubtreeListed"`
	PathChecksEnabled    bool                         `json:"pathChecksEnabled"`
	Success              bool                         `json:"success"`
	Message              string                       `json:"message,omitempty"`
}

// PathIssuesRemainingError is returned when Start Copy is blocked by active path issues.
type PathIssuesRemainingError struct {
	Count  int
	Issues []PathIssue
}

func (e *PathIssuesRemainingError) Error() string {
	if e == nil {
		return "some destination names still need attention"
	}
	return fmt.Sprintf("some destination names still need attention (%d remaining)", e.Count)
}
