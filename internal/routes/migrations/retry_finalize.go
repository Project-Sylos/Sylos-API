package migrations

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/Project-Sylos/Sylos-API/internal/corebridge"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

// retryFinalize handles POST /api/migrations/{migrationID}/retry-finalize
func (h handler) retryFinalize(ctx *middleware.Context, payload corebridge.SweepConfigRequest) {
	migrationID := chi.URLParam(ctx.Request(), "migrationID")
	if migrationID == "" {
		ctx.Error(http.StatusBadRequest, "migration id is required", nil)
		return
	}

	response, err := h.mgr.RetryFinalize(ctx.Request().Context(), migrationID, payload)
	if err != nil {
		statusCode := http.StatusInternalServerError
		if !response.Success && response.Error != "" {
			statusCode = http.StatusBadRequest
		}
		h.logger.Error().
			Err(err).
			Str("migration_id", migrationID).
			Msg("failed to retry finalize")
		ctx.Response(statusCode, response)
		return
	}

	ctx.Response(http.StatusAccepted, response)
}
