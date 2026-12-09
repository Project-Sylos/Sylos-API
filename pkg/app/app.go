package app

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/Project-Sylos/Sylos-API/internal/auth"
	"github.com/Project-Sylos/Sylos-API/internal/auth/jwtsecret"
	"github.com/Project-Sylos/Sylos-API/internal/auth/users"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/apidb"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/manager"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/masterkey"
	"github.com/Project-Sylos/Sylos-API/internal/oauthbuiltin"
	"github.com/Project-Sylos/Sylos-API/internal/routes"
	"github.com/Project-Sylos/Sylos-API/internal/routes/middleware"
	"github.com/Project-Sylos/Sylos-API/internal/server"
	"github.com/Project-Sylos/Sylos-API/pkg/config"
	"github.com/Project-Sylos/Sylos-API/pkg/logger"
	"github.com/Project-Sylos/Sylos-API/pkg/oauthcreds"
)

type Options struct {
	Config        config.Config
	StaticHandler http.Handler
	// Ready is closed once the HTTP listener is accepting connections (optional).
	Ready chan<- struct{}
}

func Run(ctx context.Context, opts Options) error {
	cfg := opts.Config
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	log := logger.New(cfg.Environment)
	log.Info().Msg("starting Sylos API server")

	masterKey, err := masterkey.Resolve()
	if err != nil {
		return fmt.Errorf("failed to resolve install master key: %w", err)
	}

	apiDBPath := filepath.Join(cfg.Runtime.DataDir, "sylos.api")
	if _, err := os.Stat(apiDBPath); os.IsNotExist(err) {
		log.Warn().Str("path", apiDBPath).Msg("sylos.api not found; creating a new API database")
	}

	apiDB, err := apidb.Open(cfg.Runtime.DataDir, masterKey)
	if err != nil {
		return fmt.Errorf("failed to open API database: %w", err)
	}
	defer apiDB.Close()
	log = logger.WithAPIPersist(log, apiDB)

	// When ldflags did not bake credentials, fill empty slots from oauth.env + oauth.key in cwd.
	if err := oauthbuiltin.ApplyObscuredEnvFile("oauth.env", "oauth.key"); err != nil {
		log.Warn().Err(err).Msg("failed to load oauth.env")
	}

	if n, seedErr := oauthbuiltin.SeedMissingApps(apiDB); seedErr != nil {
		log.Warn().Err(seedErr).Msg("failed to seed builtin oauth apps")
	} else if n > 0 {
		log.Info().Int("count", n).Msg("seeded builtin oauth apps")
	}

	userStore, err := users.Open(apiDB, cfg.Auth.BcryptCost)
	if err != nil {
		return fmt.Errorf("failed to open user store: %w", err)
	}
	defer userStore.Close()

	userCount, err := userStore.Count()
	if err != nil {
		return fmt.Errorf("failed to count users: %w", err)
	}

	secret, generated, err := jwtsecret.LoadOrGenerate(apiDB, cfg.JWT.Secret)
	if err != nil {
		return fmt.Errorf("failed to load jwt secret: %w", err)
	}
	cfg.JWT.Secret = secret
	if generated {
		log.Info().Msg("generated persistent jwt secret in API database")
	}

	allowAnonymous := userCount == 0
	if allowAnonymous {
		log.Info().Msg("setup mode: no users configured; API open until first admin is created")
	}

	coreBridge, err := manager.NewManager(log, cfg, apiDB)
	if err != nil {
		return fmt.Errorf("failed to initialize core bridge: %w", err)
	}

	oauthCfg, err := loadOAuthConfigFromDB(apiDB)
	if err != nil {
		log.Warn().Err(err).Msg("failed to load oauth apps from API database")
		oauthCfg = oauthcreds.Config{}
	} else if oauthCfg.GoogleDrive == nil && oauthCfg.Dropbox == nil {
		log.Info().Msg("no provider oauth apps configured; cloud sign-in requires developer app credentials")
	} else {
		log.Info().Msg("loaded provider oauth apps from API database")
	}
	coreBridge.SetOAuthCreds(oauthCfg)

	monitorCtx, monitorCancel := context.WithCancel(context.Background())
	defer monitorCancel()
	coreBridge.StartOAuthHealthMonitor(monitorCtx)

	authManager, err := auth.NewManager(auth.Config{
		Secret:         cfg.JWT.Secret,
		TTL:            cfg.JWT.AccessTokenTTL,
		AllowAnonymous: allowAnonymous,
	})
	if err != nil {
		return fmt.Errorf("failed to initialize auth manager: %w", err)
	}

	apiMiddleware := middleware.New(log, apiDB)

	router := routes.New(routes.Dependencies{
		Logger:      log,
		Manager:     coreBridge,
		AuthManager: authManager,
		Middleware:  apiMiddleware,
		DataDir:     cfg.Runtime.DataDir,
		UserStore:   userStore,
		RequestShutdown: func() {
			log.Info().Msg("API shutdown requested via logout")
			cancelRun()
		},
	})

	if opts.StaticHandler != nil {
		router.Handle("/*", opts.StaticHandler)
	}

	httpServer := server.New(server.Config{
		Address: fmt.Sprintf(":%d", cfg.HTTP.Port),
		Router:  router,
		Logger:  log,
	})

	errCh := make(chan error, 1)
	go func() {
		if err := httpServer.StartWhenReady(opts.Ready); err != nil {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return fmt.Errorf("server exited with error: %w", err)
	case <-runCtx.Done():
		log.Info().Msg("shutdown signal received")
	}

	// Soft Stop has no auto-abort; this timeout only bounds API process shutdown (soft drain + force).
	const migrationShutdownTimeout = 35 * time.Second
	migrationShutdownCtx, migrationShutdownCancel := context.WithTimeout(context.Background(), migrationShutdownTimeout)
	coreBridge.Shutdown(migrationShutdownCtx)
	migrationShutdownCancel()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Stop(shutdownCtx); err != nil {
		log.Error().Err(err).Msg("graceful shutdown failed")
		return err
	}

	log.Info().Msg("server stopped cleanly")
	return nil
}

func loadOAuthConfigFromDB(db *apidb.DB) (oauthcreds.Config, error) {
	apps, err := db.ListProviderOAuthApps()
	if err != nil {
		return oauthcreds.Config{}, err
	}
	var cfg oauthcreds.Config
	for _, app := range apps {
		creds := &oauthcreds.ProviderCredentials{
			ClientID:     app.ClientID,
			ClientSecret: app.ClientSecret,
			TenantID:     app.TenantID,
		}
		switch app.ProviderID {
		case "google_drive":
			cfg.GoogleDrive = creds
		case "dropbox":
			cfg.Dropbox = creds
		case "onedrive":
			cfg.OneDrive = creds
		case "sharepoint":
			cfg.SharePoint = creds
		case "box":
			cfg.Box = creds
		}
	}
	return cfg, nil
}
