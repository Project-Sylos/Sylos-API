package services

import (
	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"

	"github.com/Project-Sylos/Sylos-API/internal/auth/users"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/manager"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
)

type handler struct {
	logger    zerolog.Logger
	mgr       *manager.Manager
	userStore *users.Store
}

// Register mounts filesystem service discovery and browsing routes.
func Register(router chi.Router, logger zerolog.Logger, mgr *manager.Manager, userStore *users.Store, mw *middleware.Middleware) {
	h := handler{
		logger:    logger,
		mgr:       mgr,
		userStore: userStore,
	}

	router.Get("/services", middleware.NoBody(mw, h.listServices))
	router.Get("/services/{serviceID}/children", middleware.NoBody(mw, h.listChildren))
	router.Post("/services/{serviceID}/folders", middleware.JSON(mw, h.createFolder))
	router.Post("/services/{serviceID}/nodes/delete", middleware.JSON(mw, h.deleteNodes))
	router.Get("/services/{serviceID}/drives", middleware.NoBody(mw, h.listDrives))
	router.Get("/services/{serviceID}/home", middleware.NoBody(mw, h.getHomeFolder))
	router.Get("/services/{serviceID}/storage", middleware.NoBody(mw, h.getStorageInfo))
	router.Post("/services/{serviceID}/drives/mount", middleware.JSON(mw, h.mountDrive))
}
