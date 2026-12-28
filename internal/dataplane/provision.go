package dataplane

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/database"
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

// Manager owns the provisioning lifecycle of dedicated data planes.
type Manager struct {
	control *gorm.DB
	router  Router
	// settle is how long Provision waits, after closing the tenant's plane,
	// for every replica's cached "shared" decision to expire. It is the mode
	// cache TTL plus a margin; tests shorten it.
	settle time.Duration
}

// NewManager builds a data plane manager over the control-plane database.
func NewManager(control *gorm.DB, r Router) *Manager {
	ttl := modeCacheTTL
	if concrete, ok := r.(*router); ok {
		ttl = concrete.modeTTL
	}
	return &Manager{control: control, router: r, settle: ttl + 2*time.Second}
}

// knowledgePlaneTables are the control-plane tables that hold a shared
// tenant's knowledge-plane rows. A tenant may only switch to a dedicated
// plane while all of them are empty for it: there is no data move.
var knowledgePlaneTables = []string{
	"knowledges", "chunks", "chunk_images", "chunk_revisions", "knowledge_tags",
	"wiki_pages", "wiki_folders", "wiki_page_revisions", "wiki_page_issues",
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

// Provision binds a dedicated PostgreSQL to a tenant. Per the greenfield
// design this must happen before any knowledge-plane data exists for the
// tenant: there is no runtime data move between planes.
//
// The switch is two-phase so no replica can strand rows on the control plane:
//
//  1. record the store as preparing — every router now refuses the tenant's
//     knowledge plane (ErrProvisioning) once its cached mode expires;
//  2. wait out the mode cache TTL, so no replica still routes the tenant to
//     the control plane from a stale "shared" decision;
//  3. re-check that the control plane holds none of the tenant's rows, then
//     flip mode and status in one transaction.
//
// Any failure records the store as failed, which reopens the tenant on the
// shared plane.
func (m *Manager) Provision(
	ctx context.Context, tenantID uint64, cfg types.ConnectionConfig, actor string,
) error {
	return m.provision(ctx, tenantID, cfg, actor, m.settle)
}

func (m *Manager) provision(
	ctx context.Context, tenantID uint64, cfg types.ConnectionConfig, actor string, settle time.Duration,
) error {
	var tenant types.Tenant
	if err := m.control.WithContext(ctx).Select("id", "knowledge_data_plane_mode").
		Where("id = ?", tenantID).First(&tenant).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrTenantNotFound
		}
		return err
	}
	if tenant.KnowledgeDataPlaneMode.Normalize() == types.KnowledgeDataPlaneDedicated {
		return fmt.Errorf("dataplane: tenant %d is already dedicated (runtime switch is unsupported)", tenantID)
	}
	if err := m.requireEmptyControlPlane(ctx, m.control, tenantID); err != nil {
		return err
	}
	// Validate before the tenant's plane is closed: a rejected connection must
	// not leave a store row behind or interrupt the shared plane at all.
	if err := validateTarget(ctx, cfg); err != nil {
		return err
	}

	now := time.Now().UTC()
	store := types.TenantDataStore{
		TenantID:         tenantID,
		Status:           types.DataStorePreparing,
		ConnectionConfig: cfg,
		CreatedBy:        actor,
		UpdatedBy:        actor,
		LastCheckedAt:    &now,
	}
	if err := m.control.WithContext(ctx).Save(&store).Error; err != nil {
		return fmt.Errorf("record preparing data plane: %w", err)
	}
	m.router.Invalidate(tenantID)
	// From here on the state machine must reach active or failed: a caller
	// that disconnects must not leave the tenant closed in "preparing".
	ctx = context.WithoutCancel(ctx)

	if settle > 0 {
		time.Sleep(settle)
	}
	if err := m.probeAndActivate(ctx, tenantID, cfg, actor); err != nil {
		// Only a row this switch still owns may be marked failed. A concurrent
		// Provision that already activated the plane keeps its status and its
		// connection config.
		res := m.control.WithContext(ctx).Model(&types.TenantDataStore{}).
			Where("tenant_id = ? AND status = ?", tenantID, types.DataStorePreparing).
			Updates(map[string]interface{}{
				"status":     types.DataStoreFailed,
				"updated_by": actor,
			})
		if res.Error != nil {
			// The row stays "preparing" and keeps the tenant's knowledge plane
			// closed until an operator intervenes; say so instead of hiding it.
			logger.Errorf(ctx, "dataplane: record failed data store of tenant %d: %v", tenantID, res.Error)
		}
		m.router.Invalidate(tenantID)
		return err
	}
	m.router.Invalidate(tenantID)
	return nil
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
				"dataplane: tenant %d already has %d knowledge rows; provision at tenant creation",
				tenantID, n,
			)
		}
		return fmt.Errorf(
			"dataplane: tenant %d already has %d %s rows; provision at tenant creation",
			tenantID, n, table,
		)
	}
	return nil
}

func (m *Manager) probeAndActivate(
	ctx context.Context, tenantID uint64, cfg types.ConnectionConfig, actor string,
) error {
	migrateURL, err := MigrateURL(cfg)
	if err != nil {
		return err
	}
	if err := runDataPlaneMigrations(migrateURL); err != nil {
		return fmt.Errorf("migrate dedicated data plane: %w", err)
	}
	// Probe after migrations: the vector/pg_search extensions and retriever
	// schema only exist once the data plane group has been applied.
	caps, err := probeDataPlaneCapabilities(ctx, cfg)
	if err != nil {
		return fmt.Errorf("probe dedicated data plane: %w", err)
	}

	return m.control.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// The plane has been closed for a full cache TTL, so this is the
		// authoritative check: a row written before the barrier is caught
		// here instead of being stranded once the tenant reads elsewhere.
		if err := m.requireEmptyControlPlane(ctx, tx, tenantID); err != nil {
			return err
		}
		// Compare-and-set: a concurrent Provision of the same tenant loses.
		res := tx.Model(&types.Tenant{}).
			Where("id = ? AND knowledge_data_plane_mode <> ?", tenantID, types.KnowledgeDataPlaneDedicated).
			Update("knowledge_data_plane_mode", types.KnowledgeDataPlaneDedicated)
		if res.Error != nil {
			return fmt.Errorf("mark tenant dedicated: %w", res.Error)
		}
		if res.RowsAffected == 0 {
			return fmt.Errorf("dataplane: tenant %d was switched concurrently", tenantID)
		}
		now := time.Now().UTC()
		// Column-level, and only while this switch still owns the row: a
		// concurrent lifecycle action must not be overwritten by a stale
		// in-memory snapshot of the whole store.
		storeRes := tx.Model(&types.TenantDataStore{}).
			Where("tenant_id = ? AND status = ?", tenantID, types.DataStorePreparing).
			Updates(map[string]interface{}{
				"status":          types.DataStoreActive,
				"capabilities":    caps,
				"last_checked_at": &now,
				"updated_by":      actor,
			})
		if storeRes.Error != nil {
			return fmt.Errorf("activate dedicated data plane: %w", storeRes.Error)
		}
		if storeRes.RowsAffected == 0 {
			return fmt.Errorf("dataplane: data plane of tenant %d is no longer preparing", tenantID)
		}
		return nil
	})
}

// Indirection for the external PostgreSQL work so unit tests can exercise the
// control-plane state machine without a live data plane.
var (
	runDataPlaneMigrations     = database.RunDataPlaneMigrations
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
	if err := m.requireEmptyControlPlane(ctx, m.control, tenantID); err != nil {
		return err
	}

	// The operation must finish once started so a disconnected caller does
	// not leave a migrated database without an active store record.
	opCtx := context.WithoutCancel(ctx)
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
	var store types.TenantDataStore
	if err := m.control.WithContext(ctx).Where("tenant_id = ?", tenantID).First(&store).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrStoreMissing
		}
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

// Enable re-activates a previously disabled data plane after a successful probe.
func (m *Manager) Enable(ctx context.Context, tenantID uint64) error {
	if err := m.requireDedicatedTenant(ctx, tenantID); err != nil {
		return err
	}
	var store types.TenantDataStore
	if err := m.control.WithContext(ctx).Where("tenant_id = ?", tenantID).First(&store).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrStoreMissing
		}
		return err
	}
	caps, err := Capabilities(ctx, store.ConnectionConfig)
	if err != nil {
		m.router.Invalidate(tenantID)
		return fmt.Errorf("probe dedicated data plane: %w", err)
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
