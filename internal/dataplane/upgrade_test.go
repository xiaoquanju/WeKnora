package dataplane

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strconv"
	"strings"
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

// TestClaimUpgradeLease pins the cross-replica claim: one holder per plane,
// planes are independent, only active planes are claimed, a release frees the
// plane, an expired lease can be taken over, and a stale release does not free
// the lease of the replica that took over.
func TestClaimUpgradeLease(t *testing.T) {
	_, _, control := setupBarrierTest(t)
	ctx := context.Background()
	for _, s := range []types.TenantDataStore{
		{TenantID: 42, Status: types.DataStoreActive},
		{TenantID: 43, Status: types.DataStoreActive},
		{TenantID: 44, Status: types.DataStoreDisabled},
	} {
		require.NoError(t, control.Create(&s).Error)
	}

	releaseA, ok, err := claimUpgradeLease(ctx, control, 42)
	require.NoError(t, err)
	require.True(t, ok)
	_, ok, err = claimUpgradeLease(ctx, control, 42)
	require.NoError(t, err)
	require.False(t, ok, "another replica holds tenant 42")

	releaseOther, ok, err := claimUpgradeLease(ctx, control, 43)
	require.NoError(t, err)
	require.True(t, ok, "tenants are claimed independently")
	releaseOther()

	_, ok, err = claimUpgradeLease(ctx, control, 44)
	require.NoError(t, err)
	require.False(t, ok, "disabled planes are not upgraded")

	releaseA()
	releaseB, ok, err := claimUpgradeLease(ctx, control, 42)
	require.NoError(t, err)
	require.True(t, ok, "released claims can be taken again")

	// B's lease expires (its replica died); C takes over, then B's late
	// release must leave C's lease in place.
	require.NoError(t, control.Model(&types.TenantDataStore{}).Where("tenant_id = ?", 42).
		UpdateColumn("upgrade_lease_until", time.Now().UTC().Add(-time.Minute)).Error)
	releaseC, ok, err := claimUpgradeLease(ctx, control, 42)
	require.NoError(t, err)
	require.True(t, ok, "an expired lease can be taken over")
	releaseB()
	_, ok, err = claimUpgradeLease(ctx, control, 42)
	require.NoError(t, err)
	require.False(t, ok, "a stale release must not free the new holder's lease")
	releaseC()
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

// stubPlaneOps swaps the external PostgreSQL work for the retry tests and
// counts migration attempts.
type stubPlaneOps struct {
	mu       sync.Mutex
	attempts int
	fail     bool
	dirty    bool
}

func (s *stubPlaneOps) install(t *testing.T) {
	t.Helper()
	oldMigrate, oldProbe, oldState, oldClaim := runDataPlaneMigrations, probeDataPlaneCapabilities, readDataPlaneSchemaState, claimUpgrade
	t.Cleanup(func() {
		runDataPlaneMigrations, probeDataPlaneCapabilities = oldMigrate, oldProbe
		readDataPlaneSchemaState, claimUpgrade = oldState, oldClaim
	})
	runDataPlaneMigrations = func(string) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.attempts++
		if s.fail {
			return errors.New("dial tcp: connection refused")
		}
		return nil
	}
	probeDataPlaneCapabilities = func(context.Context, types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
		return types.DataPlaneCapabilities{SchemaVersion: dataPlaneSchemaVersion}, nil
	}
	readDataPlaneSchemaState = func(types.ConnectionConfig) (uint, bool, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.dirty {
			return dataPlaneSchemaVersion, true, nil
		}
		return dataPlaneSchemaVersion - 1, false, nil
	}
	claimUpgrade = func(context.Context, *gorm.DB, uint64) (func(), bool, error) {
		return func() {}, true, nil
	}
}

func (s *stubPlaneOps) set(fail, dirty bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail, s.dirty = fail, dirty
}

func (s *stubPlaneOps) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

func seedStalePlane(t *testing.T, control *gorm.DB, id uint64) {
	t.Helper()
	require.NoError(t, control.Create(&types.Tenant{
		ID: id, Name: "t", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	require.NoError(t, control.Create(&types.TenantDataStore{
		TenantID: id, Status: types.DataStoreActive,
		Capabilities:     types.DataPlaneCapabilities{SchemaVersion: dataPlaneSchemaVersion - 1},
		ConnectionConfig: types.ConnectionConfig{Host: "db", Username: "u", Database: "d"},
	}).Error)
}

func readCaps(t *testing.T, control *gorm.DB, id uint64) types.DataPlaneCapabilities {
	t.Helper()
	var store types.TenantDataStore
	require.NoError(t, control.Where("tenant_id = ?", id).First(&store).Error)
	return store.Capabilities
}

// TestTransientUpgradeFailureRetriesWithBackoff: an unreachable plane is not
// retried before its backoff, is retried after it with a doubled backoff, and
// a success clears the retry state.
func TestTransientUpgradeFailureRetriesWithBackoff(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	ops := &stubPlaneOps{}
	ops.install(t)
	seedStalePlane(t, control, 7)

	ops.set(true, false)
	before := time.Now().UTC()
	m.UpgradeAll(ctx)
	caps := readCaps(t, control, 7)
	require.Equal(t, 1, ops.count())
	require.Equal(t, 1, caps.UpgradeAttempts)
	require.False(t, caps.SchemaDirty)
	require.NotEmpty(t, caps.UpgradeError)
	require.NotNil(t, caps.NextUpgradeAt)
	require.WithinDuration(t, before.Add(time.Minute), *caps.NextUpgradeAt, 5*time.Second)

	m.UpgradeAll(ctx)
	require.Equal(t, 1, ops.count(), "not retried before the backoff has passed")

	past := time.Now().UTC().Add(-time.Second)
	caps.NextUpgradeAt = &past
	require.NoError(t, control.Model(&types.TenantDataStore{}).Where("tenant_id = ?", 7).
		Update("capabilities", caps).Error)
	before = time.Now().UTC()
	m.UpgradeAll(ctx)
	caps = readCaps(t, control, 7)
	require.Equal(t, 2, ops.count(), "retried once the backoff has passed")
	require.Equal(t, 2, caps.UpgradeAttempts)
	require.WithinDuration(t, before.Add(2*time.Minute), *caps.NextUpgradeAt, 5*time.Second)

	ops.set(false, false)
	caps.NextUpgradeAt = &past
	require.NoError(t, control.Model(&types.TenantDataStore{}).Where("tenant_id = ?", 7).
		Update("capabilities", caps).Error)
	m.UpgradeAll(ctx)
	caps = readCaps(t, control, 7)
	require.Equal(t, 3, ops.count())
	require.True(t, schemaCurrent(caps))
	require.Zero(t, caps.UpgradeAttempts)
	require.Nil(t, caps.NextUpgradeAt)
}

// TestDirtyUpgradeFailureNeedsAnOperator: a migration that failed partway
// leaves the plane dirty. The sweep stops retrying it and says where it
// stopped; the admin action still runs immediately.
func TestDirtyUpgradeFailureNeedsAnOperator(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ctx := context.Background()
	ops := &stubPlaneOps{}
	ops.install(t)
	seedStalePlane(t, control, 8)

	ops.set(true, true)
	m.UpgradeAll(ctx)
	caps := readCaps(t, control, 8)
	require.Equal(t, 1, ops.count())
	require.True(t, caps.SchemaDirty)
	require.Equal(t, dataPlaneSchemaVersion, caps.SchemaVersion)
	require.False(t, caps.RetrieverReady)
	require.Nil(t, caps.NextUpgradeAt, "no automatic retry for a dirty plane")
	require.Contains(t, caps.UpgradeError, "partway through migration")

	m.UpgradeAll(ctx)
	require.Equal(t, 1, ops.count(), "the sweep leaves a dirty plane alone")

	// The operator repaired the database and cleared the dirty flag.
	ops.set(false, false)
	_, err := m.Upgrade(ctx, 8)
	require.NoError(t, err)
	require.Equal(t, 2, ops.count())
	caps = readCaps(t, control, 8)
	require.True(t, schemaCurrent(caps))
	require.False(t, caps.SchemaDirty)
}

// TestUnreadableSchemaStateCountsAsTransient: when the plane cannot even be
// asked for its migration state (it is down), the failure is retried.
func TestUnreadableSchemaStateCountsAsTransient(t *testing.T) {
	store := &types.TenantDataStore{TenantID: 9}
	old := readDataPlaneSchemaState
	t.Cleanup(func() { readDataPlaneSchemaState = old })
	readDataPlaneSchemaState = func(types.ConnectionConfig) (uint, bool, error) {
		return 0, false, errors.New("dial tcp: i/o timeout")
	}
	caps := failedUpgradeCapabilities(context.Background(), store, time.Now().UTC())
	require.NotNil(t, caps.NextUpgradeAt)
	require.False(t, caps.SchemaDirty)
}

func TestUpgradeBackoff(t *testing.T) {
	for attempts, want := range map[int]time.Duration{
		1: time.Minute, 2: 2 * time.Minute, 3: 4 * time.Minute,
		6: 32 * time.Minute, 7: time.Hour, 1000: time.Hour,
	} {
		require.Equal(t, want, upgradeBackoff(attempts), "attempts=%d", attempts)
	}
}

// TestRunUpgradesSweepsUntilCancelled: a plane that falls behind after
// startup is picked up by a later sweep, and the loop exits on cancel.
func TestRunUpgradesSweepsUntilCancelled(t *testing.T) {
	m, _, control := setupBarrierTest(t)
	ops := &stubPlaneOps{}
	ops.install(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.RunUpgrades(ctx, 10*time.Millisecond)
	}()

	seedStalePlane(t, control, 11)
	require.Eventually(t, func() bool { return schemaCurrent(readCaps(t, control, 11)) },
		2*time.Second, 10*time.Millisecond)

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunUpgrades did not stop after cancel")
	}
}

func TestUpgradeIntervalFromEnv(t *testing.T) {
	t.Setenv("DATA_PLANE_UPGRADE_INTERVAL_MIN", "")
	require.Equal(t, defaultUpgradeInterval, UpgradeInterval())
	t.Setenv("DATA_PLANE_UPGRADE_INTERVAL_MIN", "1")
	require.Equal(t, time.Minute, UpgradeInterval())
}

// TestFailedUpgradeClassifiesRealDirtyPlane runs the real migration and
// schema-state reads against PostgreSQL: a plane left dirty by a failed
// migration is refused by golang-migrate and recorded as needing an operator.
// Opt-in: set WEKNORA_DATAPLANE_TEST_PG_URL to an empty, disposable database
// that meets the data plane prerequisites (pgvector and pg_search).
func TestFailedUpgradeClassifiesRealDirtyPlane(t *testing.T) {
	dsn := os.Getenv("WEKNORA_DATAPLANE_TEST_PG_URL")
	if dsn == "" {
		t.Skip("WEKNORA_DATAPLANE_TEST_PG_URL is not set")
	}
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	password, _ := u.User.Password()
	port, err := strconv.Atoi(u.Port())
	require.NoError(t, err)
	cfg := types.ConnectionConfig{
		Host: u.Hostname(), Port: port, Username: u.User.Username(), Password: password,
		Database: strings.TrimPrefix(u.Path, "/"), SSLMode: u.Query().Get("sslmode"),
	}
	migrateURL, err := MigrateURL(cfg)
	require.NoError(t, err)
	require.NoError(t, migrateDataPlane(migrateURL))

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Exec("UPDATE dataplane_schema_migrations SET dirty = true").Error)
	t.Cleanup(func() { _ = db.Exec("UPDATE dataplane_schema_migrations SET dirty = false").Error })

	require.Error(t, migrateDataPlane(migrateURL), "golang-migrate refuses a dirty database")
	store := &types.TenantDataStore{TenantID: 1, ConnectionConfig: cfg}
	caps := failedUpgradeCapabilities(context.Background(), store, time.Now().UTC())
	require.True(t, caps.SchemaDirty)
	require.Equal(t, dataPlaneSchemaVersion, caps.SchemaVersion)
	require.Nil(t, caps.NextUpgradeAt)
	require.False(t, upgradeDue(caps, time.Now().UTC().Add(24*time.Hour)))
}
