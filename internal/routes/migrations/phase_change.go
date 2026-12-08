package migrations

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/Project-Sylos/Sylos-API/internal/corebridge"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/manager"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/migrationops"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

type PhaseChangeRequest struct {
	Phase string `json:"phase"` // "traversal" or "copy"
	corebridge.StartMigrationRequest
}

// changePhase handles POST /api/migrations/{migrationID}/phase-change
func (h handler) changePhase(ctx *middleware.Context, payload PhaseChangeRequest) {
	migrationID := chi.URLParam(ctx.Request(), "migrationID")
	if migrationID == "" {
		ctx.Error(http.StatusBadRequest, "migration id is required", nil)
		return
	}

	// Validate phase
	if payload.Phase == "" {
		ctx.Error(http.StatusBadRequest, "phase is required (must be 'traversal', 'copy', or 'delete')", nil)
		return
	}

	if payload.Phase != "traversal" && payload.Phase != "copy" && payload.Phase != "delete" {
		ctx.Error(http.StatusBadRequest, "invalid phase (must be 'traversal', 'copy', or 'delete')", nil)
		return
	}

	// Ensure migration ID is set in request
	if payload.MigrationID == "" {
		payload.MigrationID = migrationID
	}
	if payload.Options.MigrationID == "" {
		payload.Options.MigrationID = migrationID
	}

	if payload.Phase == "copy" {
		mig, err := h.mgr.GetMigration(ctx.Request().Context(), migrationID)
		if err != nil {
			if errors.Is(err, corebridge.ErrMigrationNotFound) {
				ctx.Error(http.StatusNotFound, "migration not found", err)
				return
			}
			ctx.Error(http.StatusInternalServerError, "failed to get migration", err)
			return
		}
		h.mgr.SyncPathCheckProviders(migrationID, mig)
		if err := migrationops.EnsurePathIssuesClearForCopy(mig); err != nil {
			var remaining *corebridge.PathIssuesRemainingError
			if errors.As(err, &remaining) {
				ctx.Response(http.StatusConflict, map[string]any{
					"success":   false,
					"errorCode": corebridge.ErrCodePathIssuesRemaining,
					"error":     "Some destination names still need attention.",
					"message":   "Some destination names still need attention.",
					"count":     remaining.Count,
					"issues":    remaining.Issues,
				})
				return
			}
			ctx.Error(http.StatusInternalServerError, "failed to check destination names", err)
			return
		}
	}

	if health, err := h.mgr.EnsureFSHealthFresh(ctx.Request().Context(), migrationID); err != nil {
		var failed *manager.FSHealthFailedError
		if errors.As(err, &failed) {
			ctx.Response(http.StatusOK, failed.Report)
			return
		}
		if health != nil && !health.OK {
			ctx.Response(http.StatusOK, *health)
			return
		}
		ctx.Error(http.StatusBadRequest, err.Error(), err)
		return
	}

	// Validate synchronously before starting background operation
	// This allows us to return immediate errors to the client
	bgCtx := context.Background()
	migration, err := h.mgr.ChangePhase(bgCtx, migrationID, payload.Phase, payload.StartMigrationRequest)
	if err != nil {
		var failed *manager.FSHealthFailedError
		if errors.As(err, &failed) {
			ctx.Response(http.StatusOK, failed.Report)
			return
		}
		// Return error response with success: false
		h.logger.Error().
			Err(err).
			Str("migration_id", migrationID).
			Str("phase", payload.Phase).
			Msg("failed to change phase")

		// Determine appropriate HTTP status code
		statusCode := http.StatusInternalServerError
		if strings.Contains(err.Error(), "invalid phase") ||
			strings.Contains(err.Error(), "pending retries") ||
			strings.Contains(err.Error(), "running background tasks") ||
			strings.Contains(err.Error(), "DB file not found") {
			statusCode = http.StatusBadRequest
		}

		ctx.Response(statusCode, corebridge.Migration{
			ID:      migrationID,
			Status:  "error",
			Success: false,
		})
		return
	}

	// Phase change accepted, ETL will run in background
	h.logger.Info().
		Str("migration_id", migration.ID).
		Str("phase", payload.Phase).
		Str("status", migration.Status).
		Msg("phase change started in background")

	// Return immediately with accepted status
	ctx.Response(http.StatusAccepted, migration)
}
