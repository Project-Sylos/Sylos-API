package migrations

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/Project-Sylos/Sylos-API/internal/corebridge"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/migrationops"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

func (h handler) stats(ctx *middleware.Context) {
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
	view := ctx.Request().URL.Query().Get("view")
	if view != "" && view != "source-cleanup" && view != "copy-plan" {
		ctx.Error(http.StatusBadRequest, "unsupported stats view", nil)
		return
	}
	stats, err := migrationops.PathReviewStatsFromMigration(mig, view)
	if err != nil {
		ctx.Error(http.StatusInternalServerError, "failed to get path review stats", err)
		return
	}
	ctx.Response(http.StatusOK, stats)
}
