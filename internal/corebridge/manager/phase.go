package manager

import (
	"context"
	"fmt"

	"github.com/Project-Sylos/Migration-Engine/pkg/migration"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge"
)

// getMigrationPhase maps the engine phase to a coarse API phase for locking/UX.
// Engine phases: roots-set, filters-set, traversal-in-progress, awaiting-traversal-review, copy-in-progress, awaiting-copy-review.
func (m *Manager) getMigrationPhase(migrationID string) (string, error) {
	mig, err := m.GetMigration(context.TODO(), migrationID)
	if err != nil {
		return "unknown", err
	}
	p := mig.Phase()
	switch p {
	case migration.PhaseCreated, migration.PhaseFiltersSet:
		return "roots", nil
	case migration.PhaseTraversing, migration.PhaseTraversalSuspended, migration.PhaseTraversalFinalizing, migration.PhaseTraversalFinalizeFailed, migration.PhaseTraversalReview:
		return "traversal", nil
	case migration.PhaseCopying, migration.PhaseCopySuspended, migration.PhaseCopyFinalizing, migration.PhaseCopyFinalizeFailed, migration.PhaseCopyReview:
		return "copy", nil
	case migration.PhaseDeleting, migration.PhaseDeleteSuspended, migration.PhaseDeleteFinalizing, migration.PhaseDeleteFinalizeFailed, migration.PhaseDeleteReview:
		return "delete", nil
	default:
		return "unknown", nil
	}
}

func (m *Manager) checkPhaseLock(migrationID string, operation string) error {
	switch operation {
	case "setRoot":
		// Import attention re-auth is allowed past roots; quiet SetRoot preserves phase.
		if m.migrationNeedsAttention(migrationID) {
			return nil
		}
		plan := m.rootsMgr.GetPlan(migrationID)
		if plan != nil && plan.HasSource && plan.HasDestination {
			phase, err := m.getMigrationPhase(migrationID)
			if err != nil {
				return fmt.Errorf("failed to determine migration phase: %w", err)
			}
			if phase == "traversal" || phase == "copy" || phase == "delete" {
				return fmt.Errorf("root selection is locked: migration is in %s phase", phase)
			}
		}
		return nil
	case "startTraversal", "retrySweep", "exclude", "unexclude", "markRetry":
		phase, err := m.getMigrationPhase(migrationID)
		if err != nil {
			return fmt.Errorf("failed to determine migration phase: %w", err)
		}
		if operation == "exclude" || operation == "unexclude" {
			if phase == "copy" || phase == "delete" {
				return fmt.Errorf("exclusion operations are locked: migration is in %s phase (exclusion only applies to traversal)", phase)
			}
		} else if phase == "copy" || phase == "delete" {
			return fmt.Errorf("traversal operations are locked: migration is in %s phase", phase)
		}
	}

	return nil
}

func (m *Manager) CheckPendingWork(ctx context.Context, migrationID string) (corebridge.PendingWorkResponse, error) {
	mig, err := m.GetMigration(ctx, migrationID)
	if err != nil {
		return corebridge.PendingWorkResponse{}, err
	}
	retriesCount, err := mig.PathReviewPendingRetryCount()
	if err != nil {
		return corebridge.PendingWorkResponse{}, fmt.Errorf("read pending retry stats: %w", err)
	}

	rec, err := m.getMigrationRecord(migrationID)
	hasUnsavedChanges := false
	if err == nil {
		hasUnsavedChanges = rec.HasPathReviewChanges
	}

	return corebridge.PendingWorkResponse{
		HasPendingRetries:    retriesCount > 0,
		HasPathReviewChanges: hasUnsavedChanges,
		PendingRetriesCount:  retriesCount,
	}, nil
}
