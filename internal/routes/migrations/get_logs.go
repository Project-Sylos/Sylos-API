package migrations

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/Project-Sylos/Sylos-API/internal/corebridge"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/migrationops"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

func (h handler) getLogs(ctx *middleware.Context, req corebridge.GetLogsRequest) {
	migrationID := chi.URLParam(ctx.Request(), "migrationID")
	if migrationID == "" {
		ctx.Error(http.StatusBadRequest, "migration id is required", nil)
		return
	}

	mig, err := h.mgr.GetMigration(ctx.Request().Context(), migrationID)
	if err != nil {
		if errors.Is(err, corebridge.ErrMigrationNotFound) {
			ctx.Error(http.StatusNotFound, "migration not found", err)
			return
		}
		ctx.Error(http.StatusInternalServerError, "failed to get migration", err)
		return
	}
	logs, err := migrationops.GetLogsFromMigration(mig, req)
	if err != nil {
		ctx.Error(http.StatusInternalServerError, "failed to get logs", err)
		return
	}
	ctx.Response(http.StatusOK, logs)
}
