package migrations

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/Project-Sylos/Sylos-API/internal/corebridge"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/migrationops"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

// excludeNodes handles JSON body request
func (h handler) excludeNodes(ctx *middleware.Context, payload corebridge.ExclusionRequest) {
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
	if payload.Search != nil {
		if !migrationops.SearchRequestHasFilter(*payload.Search) {
			ctx.Error(http.StatusBadRequest, "exclude-by-search requires a search predicate", nil)
			return
		}
		h.logger.Info().Str("migration_id", migrationID).Msg("excluding nodes by search")
		result, err := migrationops.ExcludeBySearch(mig, *payload.Search, payload.ExceptNodeIDs)
		if err != nil {
			if writeReviewOpBusy(ctx, err) {
				return
			}
			ctx.Error(http.StatusInternalServerError, "failed to exclude by search", err)
			return
		}
		if !result.Success {
			ctx.Error(http.StatusBadRequest, result.Error, nil)
			return
		}
		_ = h.mgr.MarkPathReviewChanges(ctx.Request().Context(), migrationID, true)
		ctx.Response(http.StatusOK, result)
		return
	}
	h.logger.Info().Str("migration_id", migrationID).Interface("request", payload).Msg("excluding nodes")

	result, err := migrationops.SetNodesExcluded(mig, payload, true)
	if err != nil {
		if writeReviewOpBusy(ctx, err) {
			return
		}
		ctx.Error(http.StatusInternalServerError, "failed to exclude nodes", err)
		return
	}
	if !result.Success {
		ctx.Error(http.StatusBadRequest, result.Error, nil)
		return
	}
	_ = h.mgr.MarkPathReviewChanges(ctx.Request().Context(), migrationID, true)
	ctx.Response(http.StatusOK, result)
}

// unexcludeNodes handles JSON body request
func (h handler) unexcludeNodes(ctx *middleware.Context, payload corebridge.ExclusionRequest) {
	migrationID := chi.URLParam(ctx.Request(), "migrationID")
	if migrationID == "" {
		ctx.Error(http.StatusBadRequest, "migration id is required", nil)
		return
	}
	h.logger.Info().Str("migration_id", migrationID).Interface("request", payload).Msg("unexcluding nodes")

	mig, err := h.mgr.GetMigration(ctx.Request().Context(), migrationID)
	if err != nil {
		if errors.Is(err, corebridge.ErrMigrationNotFound) {
			ctx.Error(http.StatusNotFound, "migration not found", err)
			return
		}
		ctx.Error(http.StatusInternalServerError, "failed to get migration", err)
		return
	}
	if payload.Search != nil {
		if !migrationops.SearchRequestHasFilter(*payload.Search) {
			ctx.Error(http.StatusBadRequest, "unexclude-by-search requires a search predicate", nil)
			return
		}
		h.logger.Info().Str("migration_id", migrationID).Msg("unexcluding nodes by search")
		result, err := migrationops.UnexcludeBySearch(mig, *payload.Search, payload.ExceptNodeIDs)
		if err != nil {
			if writeReviewOpBusy(ctx, err) {
				return
			}
			ctx.Error(http.StatusInternalServerError, "failed to unexclude by search", err)
			return
		}
		if !result.Success {
			ctx.Error(http.StatusBadRequest, result.Error, nil)
			return
		}
		_ = h.mgr.MarkPathReviewChanges(ctx.Request().Context(), migrationID, true)
		ctx.Response(http.StatusOK, result)
		return
	}
	result, err := migrationops.SetNodesExcluded(mig, payload, false)
	if err != nil {
		if writeReviewOpBusy(ctx, err) {
			return
		}
		ctx.Error(http.StatusInternalServerError, "failed to unexclude nodes", err)
		return
	}
	if !result.Success {
		ctx.Error(http.StatusBadRequest, result.Error, nil)
		return
	}
	_ = h.mgr.MarkPathReviewChanges(ctx.Request().Context(), migrationID, true)
	ctx.Response(http.StatusOK, result)
}
