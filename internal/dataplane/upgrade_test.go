package dataplane

import (
	"context"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// TestUpgradeAllMigratesOnlyClaimedStalePlanes pins how UpgradeAll picks
// planes: current ones are skipped without dialing, disabled ones are left for
// Enable, and a plane claimed by another replica is not touched here.
func TestUpgradeAllMigratesOnlyClaimedStalePlanes(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	current := types.DataPlaneCapabilities{SchemaVersion: dataPlaneSchemaVersion}
	stale := types.DataPlaneCapabilities{SchemaVersion: dataPlaneSchemaVersion - 1}
	failed := types.DataPlaneCapabilities{SchemaVersion: dataPlaneSchemaVersion, UpgradeError: "schema upgrade failed"}
	planes := []struct {
		id     uint64
		status types.TenantDataStoreStatus
		caps   types.DataPlaneCapabilities
	}{
		{1, types.DataStoreActive, current}, // already current
		{2, types.DataStoreActive, stale},   // migrated
		{3, types.DataStoreActive, failed},  // last attempt failed: retried
		{4, types.DataStoreDisabled, stale}, // Enable migrates it
		{5, types.DataStoreActive, stale},   // claimed by another replica
	}
	for _, p := range planes {
		require.NoError(t, control.Create(&types.Tenant{
			ID: p.id, Name: "t", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
		}).Error)
		require.NoError(t, control.Create(&types.TenantDataStore{
			TenantID: p.id, Status: p.status, Capabilities: p.caps,
			ConnectionConfig: types.ConnectionConfig{Host: "db", Username: "u", Database: "d" + string(rune('0'+p.id))},
		}).Error)
	}

	oldMigrate, oldProbe, oldClaim := runDataPlaneMigrations, probeDataPlaneCapabilities, claimUpgrade
	t.Cleanup(func() {
		runDataPlaneMigrations, probeDataPlaneCapabilities, claimUpgrade = oldMigrate, oldProbe, oldClaim
	})
	var mu sync.Mutex
	var migrated []string
	runDataPlaneMigrations = func(url string) error {
		mu.Lock()
		defer mu.Unlock()
		migrated = append(migrated, url)
		return nil
	}
	probeDataPlaneCapabilities = func(context.Context, types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
		return current, nil
	}
	var claims, releases int
	claimUpgrade = func(_ context.Context, _ *gorm.DB, tenantID uint64) (func(), bool, error) {
		mu.Lock()
		defer mu.Unlock()
		if tenantID == 5 {
			return nil, false, nil
		}
		claims++
		return func() {
			mu.Lock()
			defer mu.Unlock()
			releases++
		}, true, nil
	}

	m.UpgradeAll(ctx)

	require.Len(t, migrated, 2, "only the stale and the previously failed plane are migrated")
	joined := migrated[0] + migrated[1]
	require.Contains(t, joined, "/d2")
	require.Contains(t, joined, "/d3")
	require.Equal(t, claims, releases, "every claim is released")
	for _, id := range []uint64{2, 3} {
		var store types.TenantDataStore
		require.NoError(t, control.Where("tenant_id = ?", id).First(&store).Error)
		require.True(t, schemaCurrent(store.Capabilities), "tenant %d", id)
	}
	var claimed types.TenantDataStore
	require.NoError(t, control.Where("tenant_id = ?", 5).First(&claimed).Error)
	require.Equal(t, stale.SchemaVersion, claimed.Capabilities.SchemaVersion)

	// A second run finds nothing to do and never claims.
	migrated, claims, releases = nil, 0, 0
	require.NoError(t, control.Model(&types.TenantDataStore{}).Where("tenant_id = ?", 5).
		Update("capabilities", current).Error)
	m.UpgradeAll(ctx)
	require.Empty(t, migrated)
	require.Zero(t, claims)
}

// TestUpgradeConcurrencyFromEnv covers the knob and its fallback.
func TestUpgradeConcurrencyFromEnv(t *testing.T) {
	t.Setenv("DATA_PLANE_UPGRADE_CONCURRENCY", "")
	require.Equal(t, defaultUpgradeConcurrency, upgradeConcurrency())
	t.Setenv("DATA_PLANE_UPGRADE_CONCURRENCY", "128")
	require.Equal(t, 128, upgradeConcurrency())
	t.Setenv("DATA_PLANE_UPGRADE_CONCURRENCY", "0")
	require.Equal(t, defaultUpgradeConcurrency, upgradeConcurrency())
}

// TestClaimUpgradeOnControlPlane checks the cross-replica claim on a real
// PostgreSQL: one holder per tenant, independent tenants, release on return.
// Opt-in: set WEKNORA_DATAPLANE_TEST_PG_URL (any PostgreSQL database).
func TestClaimUpgradeOnControlPlane(t *testing.T) {
	dsn := os.Getenv("WEKNORA_DATAPLANE_TEST_PG_URL")
	if dsn == "" {
		t.Skip("WEKNORA_DATAPLANE_TEST_PG_URL is not set")
	}
	open := func() *gorm.DB {
		db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { _ = sqlDB.Close() })
		return db
	}
	replicaA, replicaB := open(), open()
	ctx := context.Background()

	releaseA, ok, err := claimUpgradeOnControlPlane(ctx, replicaA, 42)
	require.NoError(t, err)
	require.True(t, ok)

	_, ok, err = claimUpgradeOnControlPlane(ctx, replicaB, 42)
	require.NoError(t, err)
	require.False(t, ok, "another replica holds tenant 42")
	_, ok, err = claimUpgradeOnControlPlane(ctx, replicaA, 42)
	require.NoError(t, err)
	require.False(t, ok, "the claim is per connection, not per process")

	releaseOther, ok, err := claimUpgradeOnControlPlane(ctx, replicaB, 43)
	require.NoError(t, err)
	require.True(t, ok, "tenants are claimed independently")
	releaseOther()

	releaseA()
	releaseB, ok, err := claimUpgradeOnControlPlane(ctx, replicaB, 42)
	require.NoError(t, err)
	require.True(t, ok, "released claims can be taken again")
	releaseB()
}

// TestUpgradeAllSplitsPlanesAcrossReplicas runs two replicas' UpgradeAll at
// the same time against one PostgreSQL control plane: every stale plane is
// migrated exactly once, and the replicas share the work. Opt-in: set
// WEKNORA_DATAPLANE_TEST_CONTROL_PG_URL to an empty, disposable PG database.
func TestUpgradeAllSplitsPlanesAcrossReplicas(t *testing.T) {
	dsn := os.Getenv("WEKNORA_DATAPLANE_TEST_CONTROL_PG_URL")
	if dsn == "" {
		t.Skip("WEKNORA_DATAPLANE_TEST_CONTROL_PG_URL is not set")
	}
	allowTestTargets(t)
	t.Setenv("DATA_PLANE_UPGRADE_CONCURRENCY", "8")
	newReplica := func() (*Manager, *gorm.DB) {
		db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { _ = sqlDB.Close() })
		r := NewRouter(db, Options{})
		t.Cleanup(r.Close)
		return NewManager(db, r), db
	}
	replicaA, control := newReplica()
	replicaB, _ := newReplica()
	require.NoError(t, control.Migrator().DropTable(&types.TenantDataStore{}, &types.Tenant{}))
	require.NoError(t, control.AutoMigrate(&types.Tenant{}, &types.TenantDataStore{}))
	t.Cleanup(func() { _ = control.Migrator().DropTable(&types.TenantDataStore{}, &types.Tenant{}) })

	const planes = 40
	for id := uint64(1); id <= planes; id++ {
		require.NoError(t, control.Create(&types.Tenant{
			ID: id, Name: "t", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
		}).Error)
		require.NoError(t, control.Create(&types.TenantDataStore{
			TenantID: id, Status: types.DataStoreActive,
			Capabilities:     types.DataPlaneCapabilities{SchemaVersion: dataPlaneSchemaVersion - 1},
			ConnectionConfig: types.ConnectionConfig{Host: "db", Username: "u", Database: "plane" + strconv.FormatUint(id, 10)},
		}).Error)
	}

	oldMigrate, oldProbe := runDataPlaneMigrations, probeDataPlaneCapabilities
	t.Cleanup(func() { runDataPlaneMigrations, probeDataPlaneCapabilities = oldMigrate, oldProbe })
	var mu sync.Mutex
	runs := map[string]int{}
	runDataPlaneMigrations = func(url string) error {
		time.Sleep(20 * time.Millisecond) // a migration takes a while
		mu.Lock()
		defer mu.Unlock()
		runs[url]++
		return nil
	}
	probeDataPlaneCapabilities = func(context.Context, types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
		return types.DataPlaneCapabilities{SchemaVersion: dataPlaneSchemaVersion}, nil
	}

	var wg sync.WaitGroup
	for _, m := range []*Manager{replicaA, replicaB} {
		wg.Add(1)
		go func(m *Manager) {
			defer wg.Done()
			m.UpgradeAll(context.Background())
		}(m)
	}
	wg.Wait()

	require.Len(t, runs, planes, "every stale plane is migrated")
	for url, n := range runs {
		require.Equal(t, 1, n, "%s migrated by more than one replica", url)
	}
	var stale int64
	var stores []types.TenantDataStore
	require.NoError(t, control.Find(&stores).Error)
	for _, s := range stores {
		if !schemaCurrent(s.Capabilities) {
			stale++
		}
	}
	require.Zero(t, stale)
}
