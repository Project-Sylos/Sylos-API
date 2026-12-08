package migrations

import (
	appauth "github.com/Project-Sylos/Sylos-API/internal/auth"
	"github.com/Project-Sylos/Migration-Engine/pkg/migration"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/migrationops"
	preferencesroutes "github.com/Project-Sylos/Sylos-API/internal/routes/preferences"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

func (h handler) applyReviewQueryPrefs(ctx *middleware.Context, mig *migration.Migration) {
	if mig == nil || h.userStore == nil {
		return
	}
	claims, ok := appauth.ClaimsFromContext(ctx.Request().Context())
	if !ok {
		return
	}
	raw, err := h.userStore.GetPreferencesJSON(claims.Subject)
	if err != nil {
		return
	}
	migrationops.ApplyDisableQueryTimeout(mig, preferencesroutes.DisableDBQueryTimeoutFromJSON(raw))
}
