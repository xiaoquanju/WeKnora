package dataplane

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/database"
	"github.com/Tencent/WeKnora/internal/types"
	secutils "github.com/Tencent/WeKnora/internal/utils"
	"github.com/Tencent/WeKnora/migrations"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// allowTestTargets whitelists the hosts these tests dial so the outbound SSRF
// policy stays exercised instead of stubbed out, and stubs the control-plane
// probe, which would need a live PostgreSQL.
func allowTestTargets(t *testing.T) {
	t.Helper()
	secutils.SetSSRFWhitelistFromRaw("127.0.0.1,db")
	t.Cleanup(secutils.ResetSSRFWhitelistForTest)
	old, oldBM25 := detectControlPlaneTables, checkBM25Prerequisites
	t.Cleanup(func() {
		detectControlPlaneTables = old
		checkBM25Prerequisites = oldBM25
	})
	detectControlPlaneTables = func(context.Context, types.ConnectionConfig) (bool, error) {
		return false, nil
	}
	checkBM25Prerequisites = func(context.Context, types.ConnectionConfig) error { return nil }
}

func setupManagerTest(t *testing.T) (*Manager, *fakeCatalog, *gorm.DB) {
	t.Helper()
	allowTestTargets(t)
	control, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, control.AutoMigrate(&types.Tenant{}, &types.TenantDataStore{}, &types.Knowledge{}))

	catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneShared}
	r := NewRouter(control, Options{
		Catalog:  catalog,
		OpenPool: func(string) (*gorm.DB, error) { return control, nil },
	})
	t.Cleanup(r.Close)
	return NewManager(control, r), catalog, control
}

func TestManagerStatusForSharedTenant(t *testing.T) {
	m, _, control := setupManagerTest(t)
	require.NoError(t, control.Create(&types.Tenant{ID: 10000, Name: "shared"}).Error)

	view, err := m.Status(context.Background(), 10000)
	require.NoError(t, err)
	require.Equal(t, types.KnowledgeDataPlaneShared, view.Mode)
	require.Empty(t, view.Status)
	require.Equal(t, uint64(10000), view.TenantID)

	_, err = m.Status(context.Background(), 99999)
	require.ErrorIs(t, err, ErrTenantNotFound)
}

func TestManagerDisableAndStatusView(t *testing.T) {
	m, _, control := setupManagerTest(t)
	ctx := context.Background()
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10000, Name: "t", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	now := time.Now().UTC()
	require.NoError(t, control.Create(&types.TenantDataStore{
		TenantID:         10000,
		Status:           types.DataStoreActive,
		ConnectionConfig: types.ConnectionConfig{Host: "db", Username: "u", Password: "secret"},
		Capabilities:     types.DataPlaneCapabilities{RetrieverReady: true},
		LastCheckedAt:    &now,
	}).Error)

	view, err := m.Status(ctx, 10000)
	require.NoError(t, err)
	require.Equal(t, types.KnowledgeDataPlaneDedicated, view.Mode)
	require.Equal(t, types.DataStoreActive, view.Status)
	require.True(t, view.Capabilities.RetrieverReady)
	require.Equal(t, "***", maskPlaceholderOrValue(view.ConnectionConfig.Password), "credentials must be masked")

	require.NoError(t, m.Disable(ctx, 10000))
	view, err = m.Status(ctx, 10000)
	require.NoError(t, err)
	require.Equal(t, types.DataStoreDisabled, view.Status)
	// A workspace that does not exist (or is not dedicated) has no plane to
	// disable, and the mode guard must say so instead of touching a stray row.
	require.ErrorIs(t, m.Disable(ctx, 99999), ErrTenantNotFound)
}

// TestCapabilitiesAfterDataPlaneMigrations checks the persisted capability
// snapshot against a real migrated data plane. Opt-in because CI has no
// ParadeDB service; set WEKNORA_DATAPLANE_TEST_PG_URL to an empty PG database.
func TestCapabilitiesAfterDataPlaneMigrations(t *testing.T) {
	dsn := os.Getenv("WEKNORA_DATAPLANE_TEST_PG_URL")
	if dsn == "" {
		t.Skip("WEKNORA_DATAPLANE_TEST_PG_URL is not set")
	}
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	cfg := types.ConnectionConfig{
		Host:     u.Hostname(),
		Username: u.User.Username(),
		Database: strings.TrimPrefix(u.Path, "/"),
		SSLMode:  u.Query().Get("sslmode"),
	}
	if password, ok := u.User.Password(); ok {
		cfg.Password = password
	}
	if port := u.Port(); port != "" {
		cfg.Port, err = strconv.Atoi(port)
		require.NoError(t, err)
	}
	require.NoError(t, database.RunDataPlaneMigrations(dsn))

	caps, err := Capabilities(context.Background(), cfg)
	require.NoError(t, err)
	require.True(t, caps.HasVector)
	require.Equal(t, "pg_search", caps.BM25Dialect)
	require.True(t, caps.HasBM25Index, "migrations must create embeddings_search_idx")
	require.Equal(t, dataPlaneSchemaVersion, caps.SchemaVersion)
	require.True(t, caps.RetrieverReady, "extensions and schema version must agree with retriever readiness")
}

// TestCapabilitiesOnPGTextSearchDataPlane is the dedicated-plane (空间隔离存储)
// counterpart of TestCapabilitiesAfterDataPlaneMigrations. Opt-in: set
// WEKNORA_DATAPLANE_TEST_PGTEXTSEARCH_URL to an empty PG database that has the
// pg_textsearch extension preloaded and public.weknora_bm25 already created
// (the DBA prerequisites in the design's §7.1).
func TestCapabilitiesOnPGTextSearchDataPlane(t *testing.T) {
	dsn := os.Getenv("WEKNORA_DATAPLANE_TEST_PGTEXTSEARCH_URL")
	if dsn == "" {
		t.Skip("WEKNORA_DATAPLANE_TEST_PGTEXTSEARCH_URL is not set")
	}
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	cfg := types.ConnectionConfig{
		Host:     u.Hostname(),
		Username: u.User.Username(),
		Database: strings.TrimPrefix(u.Path, "/"),
		SSLMode:  u.Query().Get("sslmode"),
	}
	if password, ok := u.User.Password(); ok {
		cfg.Password = password
	}
	if port := u.Port(); port != "" {
		cfg.Port, err = strconv.Atoi(port)
		require.NoError(t, err)
	}
	require.NoError(t, database.RunDataPlaneMigrations(dsn))

	caps, err := Capabilities(context.Background(), cfg)
	require.NoError(t, err)
	require.True(t, caps.HasVector)
	require.Equal(t, "pg_textsearch", caps.BM25Dialect)
	require.True(t, caps.HasBM25Index)
	require.Equal(t, dataPlaneSchemaVersion, caps.SchemaVersion)
	require.True(t, caps.RetrieverReady,
		"pg_textsearch data planes must be retriever-ready after migrations")
}

// retriever_ready requires version >= dataPlaneSchemaVersion. A new data-plane
// migration that forgets to bump the constant would mark a plane ready before
// it is migrated; one that bumps it past the group would never mark it ready.
func TestDataPlaneSchemaVersionIsLastMigration(t *testing.T) {
	src, err := iofs.New(migrations.DataPlaneFS, "dataplane")
	require.NoError(t, err)
	defer func() { _ = src.Close() }()

	last, err := src.First()
	require.NoError(t, err)
	for {
		next, err := src.Next(last)
		if err != nil {
			break
		}
		last = next
	}
	require.Equal(t, last, dataPlaneSchemaVersion)
}

func maskPlaceholderOrValue(v string) string {
	if v == types.RedactedSecretPlaceholder {
		return "***"
	}
	return v
}

// setupBarrierTest wires a Manager to a router that reads the real control
// plane catalog, so mode and store changes are observed end to end.
func setupBarrierTest(t *testing.T) (*Manager, Router, *gorm.DB) {
	t.Helper()
	allowTestTargets(t)
	control, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := control.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, control.AutoMigrate(&types.Tenant{}, &types.TenantDataStore{}, &types.Knowledge{}))
	// The dedicated handle must be its own database: retiring a pool drops
	// its idle connections, which would wipe a shared in-memory control DB.
	r := NewRouter(control, Options{
		OpenPool: func(string) (*gorm.DB, error) {
			return gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
		},
		ModeCacheTTL: time.Hour,
	})
	t.Cleanup(r.Close)
	return NewManager(control, r), r, control
}

func TestRetireDisablesStore(t *testing.T) {
	m, r, control := setupBarrierTest(t)
	ctx := context.Background()
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10000, Name: "t", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	require.NoError(t, control.Create(&types.TenantDataStore{
		TenantID: 10000, Status: types.DataStoreActive,
		ConnectionConfig: types.ConnectionConfig{Host: "db", Username: "u", Database: "d"},
	}).Error)
	_, err := r.ForTenant(ctx, 10000)
	require.NoError(t, err)

	require.NoError(t, m.Retire(ctx, 10000))
	_, err = r.ForTenant(ctx, 10000)
	require.ErrorIs(t, err, ErrDisabled)
	// Retiring a tenant that never had a plane is a no-op.
	require.NoError(t, m.Retire(ctx, 20000))
}

func TestManagerBindValidationAndSuccess(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	cfg := types.ConnectionConfig{
		Addr:     " 127.0.0.1:5432 ",
		Username: " u ",
		Password: "secret",
		Database: " kb_10000 ",
		SSLMode:  " disable ",
	}
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10000, Name: "dedicated", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10001, Name: "shared", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneShared,
	}).Error)

	require.ErrorIs(t, m.Bind(ctx, 99999, cfg, "admin"), ErrTenantNotFound)
	require.ErrorIs(t, m.Bind(ctx, 10001, cfg, "admin"), ErrNotDedicated)
	require.ErrorIs(t, m.Bind(ctx, 10000, types.ConnectionConfig{}, "admin"), ErrInvalidConfig)

	oldMigrate, oldProbe := runDataPlaneMigrations, probeDataPlaneCapabilities
	t.Cleanup(func() {
		runDataPlaneMigrations = oldMigrate
		probeDataPlaneCapabilities = oldProbe
	})

	runDataPlaneMigrations = func(string) error { return errors.New("migrate failed") }
	probeCalled := false
	probeDataPlaneCapabilities = func(context.Context, types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
		probeCalled = true
		return types.DataPlaneCapabilities{}, nil
	}
	require.ErrorContains(t, m.Bind(ctx, 10000, cfg, "admin"), "migrate failed")
	require.False(t, probeCalled, "probe must not run after a failed migration")
	var count int64
	require.NoError(t, control.Model(&types.TenantDataStore{}).Count(&count).Error)
	require.Zero(t, count, "a failed bind must not persist a store row")

	runDataPlaneMigrations = func(string) error { return nil }
	probeDataPlaneCapabilities = func(context.Context, types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
		return types.DataPlaneCapabilities{}, errors.New("probe failed")
	}
	require.ErrorContains(t, m.Bind(ctx, 10000, cfg, "admin"), "probe failed")
	require.NoError(t, control.Model(&types.TenantDataStore{}).Count(&count).Error)
	require.Zero(t, count, "a failed probe must leave the workspace retryable")

	probeDataPlaneCapabilities = func(
		_ context.Context, got types.ConnectionConfig,
	) (types.DataPlaneCapabilities, error) {
		require.Equal(t, "127.0.0.1:5432", got.Addr)
		require.Equal(t, "u", got.Username)
		require.Equal(t, "kb_10000", got.Database)
		require.Equal(t, "disable", got.SSLMode)
		return types.DataPlaneCapabilities{
			RetrieverReady: true, ServerVersion: "16.4", HasVector: true, BM25Dialect: "pg_search",
			HasBM25Index: true, SchemaVersion: dataPlaneSchemaVersion,
		}, nil
	}
	require.NoError(t, m.Bind(ctx, 10000, cfg, "owner"))

	var store types.TenantDataStore
	require.NoError(t, control.Where("tenant_id = ?", 10000).First(&store).Error)
	require.Equal(t, types.DataStoreActive, store.Status)
	require.Equal(t, "127.0.0.1:5432", store.ConnectionConfig.Addr)
	require.Equal(t, "secret", store.ConnectionConfig.Password)
	require.True(t, store.Capabilities.RetrieverReady)
	require.Equal(t, "owner", store.CreatedBy)
	require.NotNil(t, store.LastCheckedAt)

	view, err := m.Status(ctx, 10000)
	require.NoError(t, err)
	require.True(t, view.Configured)
	require.Equal(t, types.DataStoreActive, view.Status)
	require.Equal(t, types.KnowledgeDataPlaneDedicated, view.Mode)
	require.Equal(t, types.RedactedSecretPlaceholder, view.ConnectionConfig.Password)

	require.ErrorIs(t, m.Bind(ctx, 10000, cfg, "owner"), ErrAlreadyConfigured)
}

func TestManagerBindRejectsControlPlaneRows(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10000, Name: "dedicated", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	require.NoError(t, control.Exec(`CREATE TABLE wiki_pages (id TEXT PRIMARY KEY, tenant_id INTEGER)`).Error)
	require.NoError(t, control.Exec(`INSERT INTO wiki_pages (id, tenant_id) VALUES ('p', 10000)`).Error)

	oldMigrate := runDataPlaneMigrations
	t.Cleanup(func() { runDataPlaneMigrations = oldMigrate })
	runDataPlaneMigrations = func(string) error {
		t.Fatal("migrations must not run when the control plane already holds tenant rows")
		return nil
	}
	err := m.Bind(ctx, 10000, types.ConnectionConfig{
		Host: "db", Username: "u", Database: "d",
	}, "owner")
	require.ErrorContains(t, err, "1 wiki_pages rows")
	var count int64
	require.NoError(t, control.Model(&types.TenantDataStore{}).Count(&count).Error)
	require.Zero(t, count)
}

// The decision mirrors the branches of migrations/dataplane/000002.
func TestBM25PrerequisitesCheck(t *testing.T) {
	for _, tc := range []struct {
		name    string
		p       bm25Prerequisites
		wantErr string
	}{
		{name: "pg_search available", p: bm25Prerequisites{PGSearchAvailable: true}},
		{name: "pg_textsearch configured", p: bm25Prerequisites{TextSearchInstalled: true, TextSearchConfigured: true}},
		{name: "index already exists", p: bm25Prerequisites{IndexExists: true}},
		{
			// The migration skips pg_search once pg_textsearch is installed,
			// so the missing config must not be hidden by an available package.
			name:    "pg_textsearch without config, pg_search package present",
			p:       bm25Prerequisites{PGSearchAvailable: true, TextSearchInstalled: true},
			wantErr: "public.weknora_bm25",
		},
		{
			name: "pg_textsearch configured, pg_search package present",
			p:    bm25Prerequisites{PGSearchAvailable: true, TextSearchInstalled: true, TextSearchConfigured: true},
		},
		{
			name:    "pg_textsearch without config",
			p:       bm25Prerequisites{TextSearchInstalled: true},
			wantErr: "public.weknora_bm25",
		},
		{
			name:    "config without extension",
			p:       bm25Prerequisites{TextSearchConfigured: true},
			wantErr: "no BM25 extension",
		},
		{name: "nothing installed", wantErr: "no BM25 extension"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.p.check()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// TestManagerBindRejectsUnsafeTargets pins the pre-flight checks on a
// caller-supplied connection: an address the outbound SSRF policy blocks and a
// target that already carries control-plane tables must both be refused before
// anything is persisted and before any migration runs.
func TestManagerBindRejectsUnsafeTargets(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10000, Name: "dedicated", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)

	oldMigrate, oldDetect := runDataPlaneMigrations, detectControlPlaneTables
	t.Cleanup(func() {
		runDataPlaneMigrations = oldMigrate
		detectControlPlaneTables = oldDetect
	})
	runDataPlaneMigrations = func(string) error {
		t.Fatal("migrations must not run for a rejected target")
		return nil
	}

	// 10.1.2.3 is outside the test allow-list, so the policy rejects the bare
	// IP outright — no dial, no DNS, no store row.
	err := m.Bind(ctx, 10000, types.ConnectionConfig{
		Host: "10.1.2.3", Username: "u", Database: "d",
	}, "owner")
	require.ErrorIs(t, err, ErrInvalidConfig)

	// An allow-listed host is still refused when it already holds
	// control-plane tables: a workspace must never point at the control database.
	detectControlPlaneTables = func(context.Context, types.ConnectionConfig) (bool, error) {
		return true, nil
	}
	err = m.Bind(ctx, 10000, types.ConnectionConfig{
		Host: "db", Username: "u", Database: "d",
	}, "owner")
	require.ErrorIs(t, err, ErrInvalidConfig)

	// A pg_textsearch plane without public.weknora_bm25 would migrate without
	// a BM25 index and could never be re-migrated, so it is refused up front.
	detectControlPlaneTables = func(context.Context, types.ConnectionConfig) (bool, error) {
		return false, nil
	}
	checkBM25Prerequisites = func(context.Context, types.ConnectionConfig) error {
		return bm25Prerequisites{TextSearchInstalled: true}.check()
	}
	err = m.Bind(ctx, 10000, types.ConnectionConfig{
		Host: "db", Username: "u", Database: "d",
	}, "owner")
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.ErrorContains(t, err, "public.weknora_bm25")

	var count int64
	require.NoError(t, control.Model(&types.TenantDataStore{}).Count(&count).Error)
	require.Zero(t, count, "a rejected target must not persist a store row")
}

// TestManagerUpgrade pins the startup upgrade path: a failed migration keeps
// the plane on its last known capabilities with a visible upgrade error, and a
// later successful run records the new schema and clears the error.
func TestManagerUpgrade(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10000, Name: "t", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	require.NoError(t, control.Create(&types.Tenant{ID: 20000, Name: "shared"}).Error)
	old := types.DataPlaneCapabilities{
		RetrieverReady: true, HasVector: true, BM25Dialect: "pg_textsearch",
		HasBM25Index: true, SchemaVersion: dataPlaneSchemaVersion - 1,
	}
	require.NoError(t, control.Create(&types.TenantDataStore{
		TenantID: 10000, Status: types.DataStoreActive, Capabilities: old,
		ConnectionConfig: types.ConnectionConfig{Host: "db", Username: "u", Database: "d"},
	}).Error)

	_, err := m.Upgrade(ctx, 20000)
	require.ErrorIs(t, err, ErrNotDedicated)

	oldMigrate, oldProbe, oldState := runDataPlaneMigrations, probeDataPlaneCapabilities, readDataPlaneSchemaState
	t.Cleanup(func() {
		runDataPlaneMigrations = oldMigrate
		probeDataPlaneCapabilities = oldProbe
		readDataPlaneSchemaState = oldState
	})
	readDataPlaneSchemaState = func(types.ConnectionConfig) (uint, bool, error) {
		return dataPlaneSchemaVersion - 1, false, nil
	}
	runDataPlaneMigrations = func(string) error { return errors.New("migrate failed: secret detail") }
	_, err = m.Upgrade(ctx, 10000)
	require.ErrorContains(t, err, "migrate failed")

	var store types.TenantDataStore
	require.NoError(t, control.Where("tenant_id = ?", 10000).First(&store).Error)
	require.Equal(t, types.DataStoreActive, store.Status, "a failed upgrade keeps serving the old schema")
	require.Equal(t, old.SchemaVersion, store.Capabilities.SchemaVersion)
	require.NotEmpty(t, store.Capabilities.UpgradeError)
	require.NotContains(t, store.Capabilities.UpgradeError, "secret detail", "driver text stays in the logs")
	require.Equal(t, 1, store.Capabilities.UpgradeAttempts)
	require.NotNil(t, store.Capabilities.NextUpgradeAt, "a transient failure schedules a retry")

	runDataPlaneMigrations = func(string) error { return nil }
	probeDataPlaneCapabilities = func(context.Context, types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
		caps := old
		caps.SchemaVersion = dataPlaneSchemaVersion
		return caps, nil
	}
	// The admin action does not wait for the retry backoff.
	_, err = m.Upgrade(ctx, 10000)
	require.NoError(t, err)
	require.NoError(t, control.Where("tenant_id = ?", 10000).First(&store).Error)
	require.Equal(t, dataPlaneSchemaVersion, store.Capabilities.SchemaVersion)
	require.Empty(t, store.Capabilities.UpgradeError)
	require.Zero(t, store.Capabilities.UpgradeAttempts, "success resets the backoff")
	require.Nil(t, store.Capabilities.NextUpgradeAt)
}

func TestManagerBindRequiresCurrentSchema(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10000, Name: "t", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	oldMigrate, oldProbe := runDataPlaneMigrations, probeDataPlaneCapabilities
	t.Cleanup(func() {
		runDataPlaneMigrations = oldMigrate
		probeDataPlaneCapabilities = oldProbe
	})
	runDataPlaneMigrations = func(string) error { return nil }
	probeDataPlaneCapabilities = func(context.Context, types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
		return types.DataPlaneCapabilities{SchemaVersion: dataPlaneSchemaVersion, SchemaDirty: true}, nil
	}
	err := m.Bind(ctx, 10000, types.ConnectionConfig{Host: "db", Username: "u", Database: "d"}, "owner")
	require.ErrorContains(t, err, "dirty=true")
	var count int64
	require.NoError(t, control.Model(&types.TenantDataStore{}).Count(&count).Error)
	require.Zero(t, count)
}

func TestManagerBindRejectsDatabaseOfAnotherWorkspace(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	for _, id := range []uint64{10000, 10001} {
		require.NoError(t, control.Create(&types.Tenant{
			ID: id, Name: "t", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
		}).Error)
	}
	require.NoError(t, control.Create(&types.TenantDataStore{
		TenantID: 10000, Status: types.DataStoreDisabled,
		ConnectionConfig: types.ConnectionConfig{Host: "DB", Port: 5432, Username: "a", Database: "kb"},
	}).Error)
	oldMigrate := runDataPlaneMigrations
	t.Cleanup(func() { runDataPlaneMigrations = oldMigrate })
	runDataPlaneMigrations = func(string) error {
		t.Fatal("migrations must not run against another workspace's database")
		return nil
	}
	err := m.Bind(ctx, 10001, types.ConnectionConfig{Host: "db", Username: "b", Database: "kb"}, "owner")
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.ErrorContains(t, err, "already bound to workspace 10000")
}
