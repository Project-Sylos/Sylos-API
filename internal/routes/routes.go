package routes

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chiMiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/rs/zerolog"

	"github.com/Project-Sylos/Sylos-API/internal/auth"
	"github.com/Project-Sylos/Sylos-API/internal/auth/users"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/manager"
	adminroutes "github.com/Project-Sylos/Sylos-API/internal/routes/admin"
	authroutes "github.com/Project-Sylos/Sylos-API/internal/routes/auth"
	healthroutes "github.com/Project-Sylos/Sylos-API/internal/routes/health"
	middlewarepkg "github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
	migrationroutes "github.com/Project-Sylos/Sylos-API/internal/routes/migrations"
	oauthappsroutes "github.com/Project-Sylos/Sylos-API/internal/routes/oauthapps"
	preferencesroutes "github.com/Project-Sylos/Sylos-API/internal/routes/preferences"
	providerroutes "github.com/Project-Sylos/Sylos-API/internal/routes/providers"
	rulesetsroutes "github.com/Project-Sylos/Sylos-API/internal/routes/rulesets"
	scalingroutes "github.com/Project-Sylos/Sylos-API/internal/routes/scaling"
	serviceroutes "github.com/Project-Sylos/Sylos-API/internal/routes/services"
	setuproutes "github.com/Project-Sylos/Sylos-API/internal/routes/setup"
	usersroutes "github.com/Project-Sylos/Sylos-API/internal/routes/users"
)

type Dependencies struct {
	Logger          zerolog.Logger
	Manager         *manager.Manager
	AuthManager     *auth.Manager
	Middleware      *middlewarepkg.Middleware
	DataDir         string
	UserStore       *users.Store
	RequestShutdown func()
}

func New(deps Dependencies) chi.Router {
	router := chi.NewRouter()
	router.Use(chiMiddleware.RequestID)
	router.Use(chiMiddleware.RealIP)
	router.Use(chiMiddleware.Recoverer)
	router.Use(loggingMiddleware(deps.Logger))
	router.Use(cors.Handler(cors.Options{
		AllowedOrigins:   []string{"*"},
		AllowedMethods:   []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "X-CSRF-Token"},
		ExposedHeaders:   []string{"Link"},
		AllowCredentials: false,
		MaxAge:           300,
	}))

	mw := deps.Middleware
	if mw == nil {
		mw = middlewarepkg.New(deps.Logger, nil)
	}

	healthroutes.Register(router)
	setuproutes.RegisterPublic(router, deps.Logger, deps.UserStore, deps.AuthManager, mw)
	authroutes.Register(router, deps.Logger, deps.AuthManager, deps.UserStore, mw)

	apiRouter := chi.NewRouter()
	apiRouter.Use(deps.AuthManager.Middleware)

	healthroutes.Register(apiRouter)
	var sessions *auth.SessionRegistry
	if deps.AuthManager != nil {
		sessions = deps.AuthManager.Sessions
	}
	authroutes.RegisterProtected(apiRouter, deps.Logger, deps.UserStore, mw, sessions, deps.RequestShutdown)
	usersroutes.Register(apiRouter, deps.Logger, deps.UserStore, mw)
	serviceroutes.Register(apiRouter, deps.Logger, deps.Manager, deps.UserStore, mw)
	providerroutes.Register(apiRouter, deps.Logger, deps.Manager, mw)
	oauthappsroutes.Register(apiRouter, deps.Logger, deps.Manager, mw)
	adminroutes.Register(apiRouter, deps.Logger, deps.Manager, mw)
	migrationroutes.RegisterWithUsers(apiRouter, deps.Logger, deps.Manager, deps.UserStore, mw)
	rulesetsroutes.Register(apiRouter, deps.Logger, deps.Manager, mw)
	scalingroutes.Register(apiRouter, deps.Logger, deps.Manager, mw)
	preferencesroutes.Register(apiRouter, deps.Logger, deps.UserStore, mw)

	router.Mount("/api", apiRouter)

	return router
}

func loggingMiddleware(logger zerolog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := chiMiddleware.NewWrapResponseWriter(w, r.ProtoMajor)

			next.ServeHTTP(ww, r)

			logger.Info().
				Str("method", r.Method).
				Str("path", r.URL.Path).
				Int("status", ww.Status()).
				Int("bytes", ww.BytesWritten()).
				Dur("duration", time.Since(start)).
				Msg("request complete")
		})
	}
}
