package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	defaultHTTPPort          = 8086
	defaultBcryptCost        = 12
	defaultWorkerCount       = 10
	defaultMaxRetries        = 3
	defaultCoordinatorLead   = 4
	portableDataDirName      = "data"
	dataDirEnvVar            = "SYLOS_DATA_DIR"
	migrationDBStorageSubdir = "migration-dbs"
)

type Config struct {
	Environment string
	HTTP        HTTPConfig
	JWT         JWTConfig
	Auth        AuthConfig
	Runtime     RuntimeConfig
	Services    ServicesConfig
	Providers   ProvidersConfig
}

type AuthConfig struct {
	BcryptCost int
}

type HTTPConfig struct {
	Port int
}

type JWTConfig struct {
	Secret         string
	AccessTokenTTL time.Duration
	Generated      bool
}

type RuntimeConfig struct {
	DataDir                string
	MigrationDBStorageDir  string
	LogAddress             string
	LogLevel               string
	EnableLoggingTerminal  bool
	DefaultWorkerCount     int
	DefaultMaxRetries      int
	DefaultCoordinatorLead int
}

type ServicesConfig struct {
	Local   []LocalServiceConfig
	Spectra []SpectraServiceConfig
	Cloud   []CloudServiceConfig
}

type LocalServiceConfig struct {
	ID       string
	Name     string
	RootPath string
}

type SpectraServiceConfig struct {
	ID         string
	Name       string
	ConfigPath string
	World      string
	RootID     string
}

type CloudServiceConfig struct {
	ID         string
	Name       string
	ProviderID string
	Scopes     []string
}

// ProvidersConfig is the static catalog of enabled cloud connectors.
type ProvidersConfig map[string]ProviderConfig

type ProviderConfig struct {
	Enabled     bool
	DisplayName string
	ServiceID   string
	Scopes      []string
}

// Load returns the baked-in product configuration and ensures data directories exist.
// Data lives under <executable-dir>/data unless Runtime.DataDir or SYLOS_DATA_DIR is set.
func Load() (Config, error) {
	cfg := DefaultConfig()
	if err := cfg.NormalizeRuntime(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// DefaultConfig returns production defaults with no file or env config loading.
func DefaultConfig() Config {
	providers := make(ProvidersConfig)
	providers.applyDefaults()

	services := ServicesConfig{}
	services.applyDefaults()

	return Config{
		Environment: "production",
		HTTP: HTTPConfig{
			Port: defaultHTTPPort,
		},
		JWT: JWTConfig{
			AccessTokenTTL: 24 * time.Hour,
		},
		Auth: AuthConfig{
			BcryptCost: defaultBcryptCost,
		},
		Runtime: RuntimeConfig{
			LogLevel:               "info",
			EnableLoggingTerminal:  false,
			DefaultWorkerCount:     defaultWorkerCount,
			DefaultMaxRetries:      defaultMaxRetries,
			DefaultCoordinatorLead: defaultCoordinatorLead,
		},
		Services:  services,
		Providers: providers,
	}
}

// NormalizeRuntime resolves data directories and fills zero-value runtime defaults.
// Safe to call again after overriding Runtime.DataDir (for example from --data-dir).
func (c *Config) NormalizeRuntime() error {
	dataDir := strings.TrimSpace(c.Runtime.DataDir)
	if dataDir == "" {
		dataDir = strings.TrimSpace(os.Getenv(dataDirEnvVar))
	}
	if dataDir == "" {
		var err error
		dataDir, err = defaultPortableDataDir()
		if err != nil {
			return err
		}
	}

	absDir, err := filepath.Abs(dataDir)
	if err != nil {
		return fmt.Errorf("failed to determine absolute data dir: %w", err)
	}
	if err := os.MkdirAll(absDir, 0o755); err != nil {
		return fmt.Errorf("failed to create data dir %s: %w", absDir, err)
	}
	c.Runtime.DataDir = absDir

	migrationDBDir := c.Runtime.MigrationDBStorageDir
	if migrationDBDir == "" {
		migrationDBDir = filepath.Join(absDir, migrationDBStorageSubdir)
	}
	absMigrationDBDir, err := filepath.Abs(migrationDBDir)
	if err != nil {
		return fmt.Errorf("failed to determine absolute migration DB storage dir: %w", err)
	}
	if absMigrationDBDir == absDir {
		absMigrationDBDir = filepath.Join(absDir, migrationDBStorageSubdir)
	}
	if err := os.MkdirAll(absMigrationDBDir, 0o755); err != nil {
		return fmt.Errorf("failed to create migration DB storage dir %s: %w", absMigrationDBDir, err)
	}
	c.Runtime.MigrationDBStorageDir = absMigrationDBDir

	if c.Auth.BcryptCost <= 0 {
		c.Auth.BcryptCost = defaultBcryptCost
	}
	if c.JWT.AccessTokenTTL <= 0 {
		c.JWT.AccessTokenTTL = 24 * time.Hour
	}
	if c.HTTP.Port <= 0 {
		c.HTTP.Port = defaultHTTPPort
	}
	return nil
}

// defaultPortableDataDir returns <dir-of-this-executable>/data so zip extracts
// stay self-contained and do not reuse a machine-wide install store.
func defaultPortableDataDir() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("resolve executable path: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return filepath.Join(filepath.Dir(exe), portableDataDirName), nil
}

func (p ProvidersConfig) applyDefaults() {
	if p == nil {
		return
	}
	if _, ok := p["google_drive"]; !ok {
		p["google_drive"] = ProviderConfig{
			Enabled:     true,
			DisplayName: "Google Drive",
			ServiceID:   "google-drive",
			Scopes: []string{
				"https://www.googleapis.com/auth/drive",
			},
		}
	}
	if _, ok := p["dropbox"]; !ok {
		p["dropbox"] = ProviderConfig{
			Enabled:     true,
			DisplayName: "Dropbox",
			ServiceID:   "dropbox",
			Scopes: []string{
				"files.metadata.read",
				"files.content.read",
				"files.content.write",
				"account_info.read",
				"sharing.read",
				"team_data.team_space",
			},
		}
	}
	if _, ok := p["sftp"]; !ok {
		p["sftp"] = ProviderConfig{
			Enabled:     true,
			DisplayName: "SFTP",
			ServiceID:   "sftp",
		}
	}
	if _, ok := p["onedrive"]; !ok {
		p["onedrive"] = ProviderConfig{
			Enabled:     true,
			DisplayName: "OneDrive",
			ServiceID:   "onedrive",
			Scopes: []string{
				"Files.ReadWrite.All",
				"offline_access",
				"User.Read",
			},
		}
	}
	if _, ok := p["sharepoint"]; !ok {
		p["sharepoint"] = ProviderConfig{
			Enabled:     true,
			DisplayName: "SharePoint",
			ServiceID:   "sharepoint",
			Scopes: []string{
				"Sites.ReadWrite.All",
				"Files.ReadWrite.All",
				"offline_access",
				"User.Read",
			},
		}
	}
	if _, ok := p["box"]; !ok {
		p["box"] = ProviderConfig{
			Enabled:     true,
			DisplayName: "Box",
			ServiceID:   "box",
			Scopes: []string{
				"root_readwrite",
			},
		}
	}
	for id, cfg := range p {
		if cfg.ServiceID == "" {
			cfg.ServiceID = strings.ReplaceAll(id, "_", "-")
			p[id] = cfg
		}
		if cfg.DisplayName == "" {
			cfg.DisplayName = id
			p[id] = cfg
		}
	}
}

func (s *ServicesConfig) applyDefaults() {
	if len(s.Local) == 0 {
		s.Local = []LocalServiceConfig{{
			ID:   "local",
			Name: "Local Filesystem",
		}}
	}
}
