package auth

import (
	"net/http"
	"slices"
	"time"

	appauth "github.com/Project-Sylos/Sylos-API/internal/auth"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

type logoutRequest struct {
	APIShutdown bool `json:"apiShutdown"`
}

// logout ends the browser session (audit + registry drop + 204).
//
// When apiShutdown is true and the caller is an admin who is the last live
// session, the handler also requests a graceful API process shutdown after the
// response is written. Migrations continue until that process drain runs.
//
// Hard guarantee for normal logout (apiShutdown false): never stop migrations,
// release FS adapters, or shut down the migration engine.
func (h handler) logout(ctx *middleware.Context, req logoutRequest) {
	claims, ok := appauth.ClaimsFromContext(ctx.Request().Context())
	if !ok || claims.Subject == "" {
		ctx.Error(http.StatusUnauthorized, "unauthorized", nil)
		return
	}

	jti := claims.ID
	if req.APIShutdown {
		if !slices.Contains(claims.Roles, "admin") {
			ctx.Error(http.StatusForbidden, "only admins can shut down the API", nil)
			return
		}
		others := 0
		if h.sessions != nil {
			others = h.sessions.LiveCountExcluding(jti)
		}
		if others > 0 {
			ctx.Error(http.StatusConflict, "other users are still signed in; ask them to sign out first", nil)
			return
		}
		if err := h.userStore.RecordLogout(claims.Subject); err != nil {
			h.logger.Warn().Err(err).Str("user_id", claims.Subject).Msg("record logout audit")
		}
		if h.sessions != nil {
			h.sessions.Unregister(jti)
		}
		ctx.Response(http.StatusNoContent, nil)
		if h.requestShutdown != nil {
			go func() {
				time.Sleep(150 * time.Millisecond)
				h.requestShutdown()
			}()
		}
		return
	}

	if err := h.userStore.RecordLogout(claims.Subject); err != nil {
		h.logger.Warn().Err(err).Str("user_id", claims.Subject).Msg("record logout audit")
	}
	if h.sessions != nil {
		h.sessions.Unregister(jti)
	}
	ctx.Response(http.StatusNoContent, nil)
}
