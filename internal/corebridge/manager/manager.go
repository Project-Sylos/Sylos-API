package manager

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/Project-Sylos/Migration-Engine/pkg/migration"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/apidb"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/connections"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/migrationaccess"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/migrationfiles"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/roots"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/services"
	"github.com/Project-Sylos/Sylos-API/internal/corebridge/terminal"
	"github.com/Project-Sylos/Sylos-API/pkg/config"
	"github.com/Project-Sylos/Sylos-API/pkg/oauthcreds"
	"github.com/rs/zerolog"
)

// Manager implements corebridge.Bridge.
type Manager struct {
	logger     zerolog.Logger
	cfg        config.Config
	serviceMgr *services.ServiceManager
	connMgr    *connections.Manager
	rootsMgr   *roots.Manager
	engineMgr  *migration.MigrationManager
	*terminal.Manager
	bgTaskMgr *corebridge.BackgroundTaskManager
	apiDB     *apidb.DB
	migAccess *migrationaccess.Opener

	mu              sync.RWMutex
	runtimeByID     map[string]*runtimeMigration
	progressByID    map[string]map[string]chan corebridge.ProgressEvent
	progressCounter uint64
	oauthCreds      oauthcreds.Config

	oauthHealthReschedule   func()
	oauthHealthRescheduleMu sync.Mutex
}

type runtimeMigration struct {
	Migration     *migration.Migration
	SourceID      string
	DestinationID string
	StartedAt     time.Time
	CompletedAt   *time.Time
	Status        string
	Error         string
}

// NewManager creates a new Manager implementing corebridge.Bridge.
func NewManager(logger zerolog.Logger, cfg config.Config, apiDB *apidb.DB) (*Manager, error) {
	serviceMgr := services.NewServiceManager()
	if err := serviceMgr.LoadServices(cfg); err != nil {
		return nil, err
	}

	resolveDBPath := func(path, migrationID string) (string, error) {
		return migrationfiles.ResolveDatabasePath(cfg.Runtime.MigrationDBStorageDir, path, migrationID)
	}

	rootsMgr := roots.NewManager(logger, cfg.Runtime.MigrationDBStorageDir, serviceMgr, resolveDBPath)
	engineMgr := migration.NewMigrationManager()
	terminalMgr := terminal.NewManager(logger, cfg)
	bgTaskMgr := corebridge.NewBackgroundTaskManager(logger)

	mgr := &Manager{
		logger:       logger,
		cfg:          cfg,
		serviceMgr:   serviceMgr,
		connMgr:      connections.NewManager(),
		rootsMgr:     rootsMgr,
		engineMgr:    engineMgr,
		Manager:      terminalMgr,
		bgTaskMgr:    bgTaskMgr,
		apiDB:        apiDB,
		runtimeByID:  make(map[string]*runtimeMigration),
		progressByID: make(map[string]map[string]chan corebridge.ProgressEvent),
	}
	if apiDB != nil {
		mgr.migAccess = &migrationaccess.Opener{
			APIDB:   apiDB,
			Engine:  engineMgr,
			DataDir: cfg.Runtime.MigrationDBStorageDir,
		}
	}

	mgr.ReconcileOrphanedMigrations(context.Background())

	return mgr, nil
}

func (m *Manager) SetOAuthCreds(creds oauthcreds.Config) {
	m.oauthCreds = creds
}

func (m *Manager) oauthClientID(providerID string) string {
	switch providerID {
	case "google_drive":
		if m.oauthCreds.GoogleDrive != nil {
			return m.oauthCreds.GoogleDrive.ClientID
		}
	case "dropbox":
		if m.oauthCreds.Dropbox != nil {
			return m.oauthCreds.Dropbox.ClientID
		}
	case "onedrive":
		if m.oauthCreds.OneDrive != nil {
			return m.oauthCreds.OneDrive.ClientID
		}
	case "sharepoint":
		if m.oauthCreds.SharePoint != nil {
			return m.oauthCreds.SharePoint.ClientID
		}
	case "box":
		if m.oauthCreds.Box != nil {
			return m.oauthCreds.Box.ClientID
		}
	}
	return ""
}

func (m *Manager) oauthProviderCredentials(providerID string) (oauthcreds.ProviderCredentials, error) {
	if m.apiDB != nil {
		app, err := m.apiDB.GetProviderOAuthApp(providerID)
		if err == nil && app.ClientID != "" {
			return oauthcreds.ProviderCredentials{
				ClientID:     app.ClientID,
				ClientSecret: app.ClientSecret,
				TenantID:     app.TenantID,
			}, nil
		}
	}
	switch providerID {
	case "google_drive":
		if m.oauthCreds.GoogleDrive == nil {
			return oauthcreds.ProviderCredentials{}, fmt.Errorf("google oauth not configured: add credentials in Settings → Cloud providers")
		}
		return *m.oauthCreds.GoogleDrive, nil
	case "dropbox":
		if m.oauthCreds.Dropbox == nil {
			return oauthcreds.ProviderCredentials{}, fmt.Errorf("dropbox oauth not configured: add credentials in Settings → Cloud providers")
		}
		return *m.oauthCreds.Dropbox, nil
	case "onedrive":
		if m.oauthCreds.OneDrive == nil {
			return oauthcreds.ProviderCredentials{}, fmt.Errorf("onedrive oauth not configured: add credentials in Settings → Cloud providers")
		}
		return *m.oauthCreds.OneDrive, nil
	case "sharepoint":
		if m.oauthCreds.SharePoint == nil {
			return oauthcreds.ProviderCredentials{}, fmt.Errorf("sharepoint oauth not configured: add credentials in Settings → Cloud providers")
		}
		return *m.oauthCreds.SharePoint, nil
	case "box":
		if m.oauthCreds.Box == nil {
			return oauthcreds.ProviderCredentials{}, fmt.Errorf("box oauth not configured: add credentials in Settings → Cloud providers")
		}
		return *m.oauthCreds.Box, nil
	default:
		return oauthcreds.ProviderCredentials{}, fmt.Errorf("unsupported provider %q", providerID)
	}
}

// DataDir returns the configured runtime data directory (install DB under sylos.api/).
func (m *Manager) DataDir() string {
	if m == nil {
		return ""
	}
	return m.cfg.Runtime.DataDir
}

// MigrationDBStorageDir returns the directory that holds per-migration folders.
func (m *Manager) MigrationDBStorageDir() string {
	if m == nil {
		return ""
	}
	return m.cfg.Runtime.MigrationDBStorageDir
}

// migrationDirFor returns the absolute path to the folder for the given migration
// (e.g. migration-dbs/{id}).
func (m *Manager) migrationDirFor(migrationID string) (string, error) {
	dir := migrationfiles.MigrationDir(m.cfg.Runtime.MigrationDBStorageDir, migrationID)
	return filepath.Abs(dir)
}

func (m *Manager) logicalDatabasePath(migrationID string) (string, error) {
	dir, err := m.migrationDirFor(migrationID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, migrationID+".db"), nil
}

func (m *Manager) storedMigrationDir(migrationID string) (string, error) {
	rec, err := m.getMigrationRecord(migrationID)
	if err != nil {
		return "", err
	}
	if rec.DatabasePath == "" {
		return "", fmt.Errorf("migration %q has no stored database path", migrationID)
	}
	return migrationfiles.FolderFromDatabasePath(rec.DatabasePath, migrationID)
}

// GetMigration returns the engine *Migration for the given ID, or ErrMigrationNotFound.
// When using per-migration DBs, the engine expects the migration folder path (e.g. migration-dbs/{id}) so it can open or create the DB there.
// FS adapters are not rehydrated here; call ensureFSAdaptersRehydrated before traversal, copy, or live FS browse.
func (m *Manager) GetMigration(_ context.Context, migrationID string) (*migration.Migration, error) {
	// Live/recent runtime migrations are already open and carry their decrypted key.
	// API polling must not re-query sylos.api for the key on every request.
	m.mu.RLock()
	if rec := m.runtimeByID[migrationID]; rec != nil && rec.Migration != nil {
		mig := rec.Migration
		m.mu.RUnlock()
		return mig, nil
	}
	m.mu.RUnlock()
	if m.migAccess == nil {
		return nil, fmt.Errorf("API database not configured")
	}
	return m.migAccess.OpenMigrationDB(context.Background(), migrationID, "")
}

func (m *Manager) upsertMigrationRecord(rec apidb.MigrationRecord) error {
	if m.apiDB == nil {
		return fmt.Errorf("API database not configured")
	}
	return m.apiDB.UpsertMigration(rec)
}

func (m *Manager) getMigrationRecord(migrationID string) (apidb.MigrationRecord, error) {
	if m.apiDB == nil {
		return apidb.MigrationRecord{}, fmt.Errorf("API database not configured")
	}
	rec, err := m.apiDB.GetMigration(migrationID)
	if err != nil {
		if errors.Is(err, apidb.ErrNotFound) {
			return apidb.MigrationRecord{ID: migrationID, Name: migrationID}, nil
		}
		return apidb.MigrationRecord{}, err
	}
	return rec, nil
}

// MarkPathReviewChanges updates metadata after exclusion or retry mark/unmark.
func (m *Manager) MarkPathReviewChanges(_ context.Context, migrationID string, hasChanges bool) error {
	rec, err := m.getMigrationRecord(migrationID)
	if err != nil {
		return err
	}
	rec.HasPathReviewChanges = hasChanges
	return m.upsertMigrationRecord(rec)
}

// Ensure Manager implements corebridge.Bridge at compile time.
var _ corebridge.Bridge = (*Manager)(nil)
