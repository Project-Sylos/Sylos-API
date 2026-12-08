package preferences

import (
	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"

	"github.com/Project-Sylos/Sylos-API/internal/auth/users"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

type handler struct {
	logger    zerolog.Logger
	userStore *users.Store
}

// Register mounts preferences endpoints.
func Register(router chi.Router, logger zerolog.Logger, userStore *users.Store, mw *middleware.Middleware) {
	h := handler{
		logger:    logger,
		userStore: userStore,
	}

	router.Get("/preferences", middleware.NoBody(mw, h.getPreferences))
	router.Put("/preferences", middleware.JSON(mw, h.updatePreferences))
}
