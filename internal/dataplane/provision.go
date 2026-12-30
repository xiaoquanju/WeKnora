package dataplane

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// StatusView is the management-facing projection of a tenant data plane.
// Connection credentials are masked before serialization.
type StatusView struct {
	TenantID         uint64                       `json:"tenant_id"`
	Mode             types.KnowledgeDataPlaneMode `json:"mode"`
	Configured       bool                         `json:"configured"`
	Status           types.TenantDataStoreStatus  `json:"status"`
	Capabilities     types.DataPlaneCapabilities  `json:"capabilities"`
	LastCheckedAt    *time.Time                   `json:"last_checked_at,omitempty"`
	ConnectionConfig types.ConnectionConfig       `json:"connection_config,omitempty"`
}

// Manager owns the lifecycle of dedicated data planes: bind (the one-time
// connection of a workspace created as dedicated), upgrade, probe, disable,
// enable and retire. The mode itself is fixed when the workspace is created;
// nothing here moves data between planes.
type Manager struct {
	control *gorm.DB
	router  Router
}

// NewManager builds a data plane manager over the control-plane database.
func NewManager(control *gorm.DB, r Router) *Manager {
	return &Manager{control: control, router: r}
}

// knowledgePlaneTables are the control-plane tables that would hold a shared
// tenant's knowledge-plane rows. Bind refuses a tenant that already has rows
// in any of them: they would be stranded on the control plane.
var knowledgePlaneTables = []string{
	"knowledges", "chunks", "chunk_images", "chunk_revisions", "knowledge_tags",
	"wiki_pages", "wiki_folders", "wiki_page_revisions", "wiki_page_issues",
	"graph_nodes",
}

// controlPlaneRows returns the first knowledge-plane table that still holds
// rows of tenantID on the control plane. Tables missing from the schema
// (older or trimmed test databases) cannot hold rows and are skipped.
func controlPlaneRows(ctx context.Context, db *gorm.DB, tenantID uint64) (string, int64, error) {
	for _, table := range knowledgePlaneTables {
		if !db.Migrator().HasTable(table) {
			continue
		}
		var n int64
		if err := db.WithContext(ctx).Table(table).Where("tenant_id = ?", tenantID).Count(&n).Error; err != nil {
			return "", 0, fmt.Errorf("check existing %s rows: %w", table, err)
		}
		if n > 0 {
			return table, n, nil
		}
	}
	return "", 0, nil
}

// Status returns the current mode, probe state and capabilities.
func (m *Manager) Status(ctx context.Context, tenantID uint64) (*StatusView, error) {
	var tenant types.Tenant
	if err := m.control.WithContext(ctx).Select("id", "knowledge_data_plane_mode").
		Where("id = ?", tenantID).First(&tenant).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrTenantNotFound
		}
		return nil, fmt.Errorf("read tenant: %w", err)
	}
	view := &StatusView{
		TenantID: tenantID,
		Mode:     tenant.KnowledgeDataPlaneMode.Normalize(),
	}
	var store types.TenantDataStore
	err := m.control.WithContext(ctx).Where("tenant_id = ?", tenantID).First(&store).Error
	if err == nil {
		view.Configured = true
		view.Status = store.Status
		view.Capabilities = store.Capabilities
		view.LastCheckedAt = store.LastCheckedAt
		view.ConnectionConfig = store.ConnectionConfig.MaskSensitiveFields()
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, fmt.Errorf("read tenant data store: %w", err)
	}
	return view, nil
}

// requireEmptyControlPlane fails when the control plane still holds any of
// the tenant's knowledge-plane rows.
func (m *Manager) requireEmptyControlPlane(ctx context.Context, db *gorm.DB, tenantID uint64) error {
	table, n, err := controlPlaneRows(ctx, db, tenantID)
	if err != nil {
		return err
	}
	if n > 0 {
		if table == "knowledges" {
			return fmt.Errorf(
				"dataplane: tenant %d already has %d knowledge rows on the control plane",
				tenantID, n,
			)
		}
		return fmt.Errorf(
			"dataplane: tenant %d already has %d %s rows on the control plane",
			tenantID, n, table,
		)
	}
	return nil
}

// Indirection for the external PostgreSQL work so unit tests can exercise the
// control-plane state machine without a live data plane.
var (
	runDataPlaneMigrations     = migrateDataPlane
	probeDataPlaneCapabilities = Capabilities
	detectControlPlaneTables   = ControlPlaneTablesPresent
	checkBM25Prerequisites     = BM25Prerequisites
)

// validateTarget runs the checks that must pass before any outbound work on a
// caller-supplied connection: the SSRF policy on the dial address, the
// refusal to adopt a database that already carries control-plane tables, and
// the BM25 prerequisites migration 000002 needs to build the keyword index.
// Nothing is persisted and no migration runs when any check fails.
func validateTarget(ctx context.Context, cfg types.ConnectionConfig) error {
	if err := ValidateConnectionAddr(cfg); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	present, err := detectControlPlaneTables(ctx, cfg)
	if err != nil {
		return fmt.Errorf("inspect dedicated data plane: %w", err)
	}
	if present {
		return fmt.Errorf(
			"%w: the target database already holds control-plane tables", ErrInvalidConfig)
	}
	if err := checkBM25Prerequisites(ctx, cfg); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	return nil
}

// requireDedicatedTenant fails unless tenantID exists and uses a dedicated
// plane. Lifecycle actions must not resurrect a store row that belongs to a
// shared or deleted workspace.
func (m *Manager) requireDedicatedTenant(ctx context.Context, tenantID uint64) error {
	var tenant types.Tenant
	if err := m.control.WithContext(ctx).Select("id", "knowledge_data_plane_mode").
		Where("id = ?", tenantID).First(&tenant).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrTenantNotFound
		}
		return fmt.Errorf("read tenant: %w", err)
	}
	if tenant.KnowledgeDataPlaneMode.Normalize() != types.KnowledgeDataPlaneDedicated {
		return ErrNotDedicated
	}
	return nil
}

// Bind configures the dedicated PostgreSQL of a tenant that was created in
// dedicated mode without connection details: self-service registration, an
// admin create call with an empty connection_config, and an admin create call
// that supplied a connection in the same request all end up here. The mode
// itself is fixed at creation time; this only fills in the missing connection,
// it never moves data between planes.
//
// Validation, migration and probing run before anything is persisted, so a
// failed attempt leaves the workspace unconfigured and retryable. A workspace
// whose store row already exists (active, failed or disabled) must go through
// the admin lifecycle endpoints instead.
// bindTimeout bounds the network work of one Bind (pre-flight checks and the
// capability probe; migrations are bounded by connect_timeout).
const bindTimeout = 2 * time.Minute

// requireUnusedDatabase refuses a database another workspace is already bound
// to, disabled stores included: two workspaces in one database would see each
// other's knowledge rows through every tenant-less scan of that plane.
// Concurrent binds of the same target are not serialized; that window is
// accepted for an administrator-driven operation.
func (m *Manager) requireUnusedDatabase(ctx context.Context, tenantID uint64, cfg types.ConnectionConfig) error {
	want, err := databaseIdentity(cfg)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	var stores []types.TenantDataStore
	if err := m.control.WithContext(ctx).Where("tenant_id <> ?", tenantID).Find(&stores).Error; err != nil {
		return fmt.Errorf("read tenant data stores: %w", err)
	}
	for _, store := range stores {
		if got, err := databaseIdentity(store.ConnectionConfig); err == nil && got == want {
			return fmt.Errorf("%w: the database is already bound to workspace %d", ErrInvalidConfig, store.TenantID)
		}
	}
	return nil
}

// databaseIdentity names the physical database a config points at.
func databaseIdentity(cfg types.ConnectionConfig) (string, error) {
	host, port, _, _, dbName, _, err := resolveConfig(cfg)
	if err != nil {
		return "", err
	}
	if port == "" {
		port = "5432"
	}
	return strings.ToLower(host) + ":" + port + "/" + dbName, nil
}

func (m *Manager) Bind(
	ctx context.Context, tenantID uint64, cfg types.ConnectionConfig, actor string,
) error {
	cfg = normalizeDataPlaneConnectionConfig(cfg)
	migrateURL, err := MigrateURL(cfg)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}

	if err := m.requireDedicatedTenant(ctx, tenantID); err != nil {
		return err
	}
	var existing int64
	if err := m.control.WithContext(ctx).Model(&types.TenantDataStore{}).
		Where("tenant_id = ?", tenantID).Count(&existing).Error; err != nil {
		return fmt.Errorf("read tenant data store: %w", err)
	}
	if existing > 0 {
		return ErrAlreadyConfigured
	}
	if err := m.requireUnusedDatabase(ctx, tenantID, cfg); err != nil {
		return err
	}
	if err := m.requireEmptyControlPlane(ctx, m.control, tenantID); err != nil {
		return err
	}

	// The operation must finish once started so a disconnected caller does
	// not leave a migrated database without an active store record; the
	// timeout keeps a hanging target from holding the request forever.
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bindTimeout)
	defer cancel()
	if err := validateTarget(opCtx, cfg); err != nil {
		return err
	}
	if err := runDataPlaneMigrations(migrateURL); err != nil {
		return fmt.Errorf("migrate dedicated data plane: %w", err)
	}
	caps, err := probeDataPlaneCapabilities(opCtx, cfg)
	if err != nil {
		return fmt.Errorf("probe dedicated data plane: %w", err)
	}
	if err := requireCurrentSchema(caps); err != nil {
		return err
	}

	now := time.Now().UTC()
	store := types.TenantDataStore{
		TenantID:         tenantID,
		Status:           types.DataStoreActive,
		ConnectionConfig: cfg,
		Capabilities:     caps,
		LastCheckedAt:    &now,
		CreatedBy:        actor,
		UpdatedBy:        actor,
	}
	if err := m.control.WithContext(opCtx).Transaction(func(tx *gorm.DB) error {
		var current types.Tenant
		if err := tx.Select("id", "knowledge_data_plane_mode").
			Where("id = ?", tenantID).First(&current).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrTenantNotFound
			}
			return fmt.Errorf("read tenant: %w", err)
		}
		if current.KnowledgeDataPlaneMode.Normalize() != types.KnowledgeDataPlaneDedicated {
			return ErrNotDedicated
		}
		res := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&store)
		if res.Error != nil {
			return fmt.Errorf("record dedicated data plane: %w", res.Error)
		}
		if res.RowsAffected == 0 {
			return ErrAlreadyConfigured
		}
		return nil
	}); err != nil {
		return err
	}
	m.router.Invalidate(tenantID)
	return nil
}

func normalizeDataPlaneConnectionConfig(cfg types.ConnectionConfig) types.ConnectionConfig {
	cfg.Addr = strings.TrimSpace(cfg.Addr)
	cfg.Host = strings.TrimSpace(cfg.Host)
	cfg.Username = strings.TrimSpace(cfg.Username)
	cfg.Database = strings.TrimSpace(cfg.Database)
	cfg.SSLMode = strings.TrimSpace(cfg.SSLMode)
	if cfg.SSLMode == "" {
		// A workspace database is reached over the network and supplied by
		// the workspace owner; plaintext must be an explicit choice.
		cfg.SSLMode = "require"
	}
	return cfg
}

// Retire closes a deleted tenant's dedicated plane: the store is marked
// disabled and the local pool is released. The row and its credentials are
// kept, because tenant deletion is a soft delete and the data stays reachable
// for restore or offline cleanup. Other replicas drop their pool on idle
// eviction; their routers already refuse a deleted tenant.
func (m *Manager) Retire(ctx context.Context, tenantID uint64) error {
	err := m.control.WithContext(ctx).Model(&types.TenantDataStore{}).
		Where("tenant_id = ?", tenantID).
		Update("status", types.DataStoreDisabled).Error
	m.router.Invalidate(tenantID)
	return err
}

// Reprobe refreshes capabilities of an existing dedicated data plane.
func (m *Manager) Reprobe(ctx context.Context, tenantID uint64) (*StatusView, error) {
	if err := m.requireDedicatedTenant(ctx, tenantID); err != nil {
		return nil, err
	}
	store, err := m.readStore(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	caps, err := Capabilities(ctx, store.ConnectionConfig)
	if err != nil {
		m.router.Invalidate(tenantID)
		return nil, fmt.Errorf("probe dedicated data plane: %w", err)
	}
	now := time.Now().UTC()
	// Column-level: a concurrent disable/enable must keep its own status
	// instead of being overwritten by the snapshot read above.
	if err := m.control.WithContext(ctx).Model(&types.TenantDataStore{}).
		Where("tenant_id = ?", tenantID).
		Updates(map[string]interface{}{
			"capabilities":    caps,
			"last_checked_at": &now,
		}).Error; err != nil {
		return nil, err
	}
	m.router.Invalidate(tenantID)
	return m.Status(ctx, tenantID)
}

// Disable turns a dedicated data plane off without deleting its data.
func (m *Manager) Disable(ctx context.Context, tenantID uint64) error {
	if err := m.requireDedicatedTenant(ctx, tenantID); err != nil {
		return err
	}
	result := m.control.WithContext(ctx).Model(&types.TenantDataStore{}).
		Where("tenant_id = ?", tenantID).
		Update("status", types.DataStoreDisabled)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return ErrStoreMissing
	}
	m.router.Invalidate(tenantID)
	return nil
}

// Enable re-activates a disabled data plane. The schema is brought up to date
// first, so a plane that was offline across a release cannot come back on an
// old schema.
func (m *Manager) Enable(ctx context.Context, tenantID uint64) error {
	if err := m.requireDedicatedTenant(ctx, tenantID); err != nil {
		return err
	}
	store, err := m.readStore(ctx, tenantID)
	if err != nil {
		return err
	}
	caps, err := m.migrateAndProbe(context.WithoutCancel(ctx), store.ConnectionConfig)
	if err != nil {
		m.router.Invalidate(tenantID)
		return err
	}
	if err := requireCurrentSchema(caps); err != nil {
		return err
	}
	now := time.Now().UTC()
	result := m.control.WithContext(ctx).Model(&types.TenantDataStore{}).
		Where("tenant_id = ?", tenantID).
		Updates(map[string]interface{}{
			"status":          types.DataStoreActive,
			"capabilities":    caps,
			"last_checked_at": &now,
		})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return ErrStoreMissing
	}
	m.router.Invalidate(tenantID)
	return nil
}

// Upgrade applies pending data plane migrations to an already bound plane and
// refreshes its capabilities. Data plane migrations only append (see
// migrations/dataplane), so a release that adds one reaches existing planes
// through here: at startup (UpgradeAll), on Enable, and from the admin API.
//
// A failed upgrade does not change the store status: the plane keeps serving
// what its current schema supports, and the failure is recorded in the
// capabilities (upgrade_error) for the admin view. The raw error, which may
// carry host names, only goes to the log.
func (m *Manager) Upgrade(ctx context.Context, tenantID uint64) (*StatusView, error) {
	if err := m.requireDedicatedTenant(ctx, tenantID); err != nil {
		return nil, err
	}
	store, err := m.readStore(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	opCtx := context.WithoutCancel(ctx)
	caps, upgradeErr := m.migrateAndProbe(opCtx, store.ConnectionConfig)
	if upgradeErr != nil {
		logger.Errorf(opCtx, "dataplane: upgrade data plane of tenant %d: %v", tenantID, upgradeErr)
		caps = store.Capabilities
		caps.UpgradeError = "schema upgrade failed; see server logs"
	}
	now := time.Now().UTC()
	if err := m.control.WithContext(opCtx).Model(&types.TenantDataStore{}).
		Where("tenant_id = ?", tenantID).
		Updates(map[string]interface{}{
			"capabilities":    caps,
			"last_checked_at": &now,
		}).Error; err != nil {
		return nil, err
	}
	m.router.Invalidate(tenantID)
	if upgradeErr != nil {
		return nil, upgradeErr
	}
	return m.Status(ctx, tenantID)
}

// upgradeConcurrency bounds how many planes UpgradeAll migrates at once.
const upgradeConcurrency = 4

// UpgradeAll upgrades every active dedicated plane. It is meant to run in the
// background after startup; one failing plane is logged and does not stop the
// others. golang-migrate takes an advisory lock per database, so replicas that
// start together serialize on each plane instead of racing.
func (m *Manager) UpgradeAll(ctx context.Context) {
	var tenantIDs []uint64
	if err := m.control.WithContext(ctx).Model(&types.TenantDataStore{}).
		Where("status = ?", types.DataStoreActive).
		Pluck("tenant_id", &tenantIDs).Error; err != nil {
		logger.Errorf(ctx, "dataplane: list data planes to upgrade: %v", err)
		return
	}
	sem := make(chan struct{}, upgradeConcurrency)
	var wg sync.WaitGroup
	for _, tenantID := range tenantIDs {
		wg.Add(1)
		sem <- struct{}{}
		go func(tenantID uint64) {
			defer wg.Done()
			defer func() { <-sem }()
			if _, err := m.Upgrade(ctx, tenantID); err != nil {
				logger.Errorf(ctx, "dataplane: tenant %d stays on its current schema: %v", tenantID, err)
			}
		}(tenantID)
	}
	wg.Wait()
}

func (m *Manager) readStore(ctx context.Context, tenantID uint64) (*types.TenantDataStore, error) {
	var store types.TenantDataStore
	if err := m.control.WithContext(ctx).Where("tenant_id = ?", tenantID).First(&store).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrStoreMissing
		}
		return nil, err
	}
	return &store, nil
}

// migrateAndProbe applies pending migrations and returns the capabilities of
// the migrated plane.
func (m *Manager) migrateAndProbe(
	ctx context.Context, cfg types.ConnectionConfig,
) (types.DataPlaneCapabilities, error) {
	migrateURL, err := MigrateURL(cfg)
	if err != nil {
		return types.DataPlaneCapabilities{}, err
	}
	if err := runDataPlaneMigrations(migrateURL); err != nil {
		return types.DataPlaneCapabilities{}, fmt.Errorf("migrate dedicated data plane: %w", err)
	}
	caps, err := probeDataPlaneCapabilities(ctx, cfg)
	if err != nil {
		return caps, fmt.Errorf("probe dedicated data plane: %w", err)
	}
	return caps, nil
}

// requireCurrentSchema refuses to mark a plane active below the schema this
// binary expects: features would fail at query time with missing relations.
func requireCurrentSchema(caps types.DataPlaneCapabilities) error {
	if caps.SchemaVersion < dataPlaneSchemaVersion || caps.SchemaDirty {
		return fmt.Errorf("dataplane: schema version %d (dirty=%t) is below the required %d",
			caps.SchemaVersion, caps.SchemaDirty, dataPlaneSchemaVersion)
	}
	return nil
}
