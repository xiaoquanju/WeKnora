package dataplane

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// A dial that hangs for one tenant must not block another tenant's lookups.
func TestPoolCacheDialsOutsideTheCacheLock(t *testing.T) {
	release := make(chan struct{})
	slowStarted := make(chan struct{})
	cache := newPoolCache(func(dsn string) (*gorm.DB, error) {
		if dsn == "slow" {
			close(slowStarted)
			<-release
		}
		return testDB(t), nil
	}, nil)
	t.Cleanup(cache.close)

	go func() { _, _ = cache.get(1, "slow") }()
	<-slowStarted

	done := make(chan error, 1)
	go func() {
		_, err := cache.get(2, "fast")
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("a slow dial for tenant 1 blocked tenant 2")
	}
	close(release)
}

// Concurrent first requests for one tenant share a single dial.
func TestPoolCacheCoalescesConcurrentDials(t *testing.T) {
	var opens atomic.Int32
	gate := make(chan struct{})
	cache := newPoolCache(func(string) (*gorm.DB, error) {
		opens.Add(1)
		<-gate
		return testDB(t), nil
	}, nil)
	t.Cleanup(cache.close)

	var wg sync.WaitGroup
	handles := make([]*gorm.DB, 8)
	for i := range handles {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			db, err := cache.get(1, "dsn")
			require.NoError(t, err)
			handles[i] = db
		}(i)
	}
	time.Sleep(50 * time.Millisecond)
	close(gate)
	wg.Wait()
	require.Equal(t, int32(1), opens.Load())
	for _, db := range handles {
		require.Same(t, handles[0], db)
	}
}

// An evicted handle leaves the cache at once but stays usable for the
// requests that already hold it; it closes when the grace period ends.
func TestPoolCacheRetiresEvictedHandlesAfterGrace(t *testing.T) {
	cache := newPoolCache(func(string) (*gorm.DB, error) { return testDB(t), nil }, nil)
	cache.maxPools = 1
	cache.grace = 100 * time.Millisecond

	held, err := cache.get(1, "dsn-1")
	require.NoError(t, err)
	_, err = cache.get(2, "dsn-2") // evicts tenant 1
	require.NoError(t, err)
	require.Equal(t, 1, cache.len())
	require.Equal(t, 1, cache.retiringLen())

	require.NoError(t, held.Exec("SELECT 1").Error, "a holder must keep working during the grace period")

	require.Eventually(t, func() bool { return cache.retiringLen() == 0 }, 2*time.Second, 10*time.Millisecond)
	require.Error(t, held.Exec("SELECT 1").Error, "the retired handle must close after the grace period")
}

// A dial still in flight when its tenant is invalidated serves the callers
// waiting for it, but must not be cached: the invalidation would otherwise be
// undone and a disabled plane would get its pool back.
func TestPoolCacheDoesNotInstallDialInvalidatedMidFlight(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{})
	var opens atomic.Int32
	cache := newPoolCache(func(string) (*gorm.DB, error) {
		if opens.Add(1) == 1 {
			close(started)
			<-gate
		}
		return testDB(t), nil
	}, nil)
	cache.grace = time.Hour
	t.Cleanup(cache.close)

	done := make(chan *gorm.DB, 1)
	go func() {
		db, err := cache.get(1, "dsn")
		require.NoError(t, err)
		done <- db
	}()
	<-started
	cache.invalidate(1)
	close(gate)
	stale := <-done
	require.NotNil(t, stale)
	require.Zero(t, cache.len(), "a dial invalidated mid-flight must not be cached")
	require.Equal(t, 1, cache.retiringLen())

	fresh, err := cache.get(1, "dsn")
	require.NoError(t, err)
	require.NotSame(t, stale, fresh)
	require.Equal(t, int32(2), opens.Load())
}

func TestPoolCacheCloseFlushesRetiringHandles(t *testing.T) {
	cache := newPoolCache(func(string) (*gorm.DB, error) { return testDB(t), nil }, nil)
	cache.maxPools = 1
	cache.grace = time.Hour

	held, err := cache.get(1, "dsn-1")
	require.NoError(t, err)
	_, err = cache.get(2, "dsn-2")
	require.NoError(t, err)
	require.Equal(t, 1, cache.retiringLen())

	cache.close()
	require.Zero(t, cache.retiringLen())
	require.Error(t, held.Exec("SELECT 1").Error)

	_, err = cache.get(3, "dsn-3")
	require.ErrorIs(t, err, errPoolCacheClosed)
}

func TestDataPlaneDSNCarriesTimeouts(t *testing.T) {
	cfg := types.ConnectionConfig{Host: "kb-pg.internal", Username: "u", Database: "d"}

	dsn, err := GORMDSN(cfg)
	require.NoError(t, err)
	require.Contains(t, dsn, "connect_timeout=5")
	require.Contains(t, dsn, "statement_timeout=120000")
	require.Contains(t, dsn, "application_name=weknora-dataplane")

	migrateURL, err := MigrateURL(cfg)
	require.NoError(t, err)
	require.Contains(t, migrateURL, "connect_timeout=5")
	require.NotContains(t, migrateURL, "statement_timeout", "migrations must not be cut off by the request timeout")

	t.Setenv("DATA_PLANE_STATEMENT_TIMEOUT_SEC", "0")
	t.Setenv("DATA_PLANE_CONNECT_TIMEOUT_SEC", "2")
	dsn, err = GORMDSN(cfg)
	require.NoError(t, err)
	require.False(t, strings.Contains(dsn, "statement_timeout"))
	require.Contains(t, dsn, "connect_timeout=2")
}

func TestRouterCachesStoreForModeTTL(t *testing.T) {
	catalog := &countingStoreCatalog{fakeCatalog: fakeCatalog{
		mode: types.KnowledgeDataPlaneDedicated, store: activeStore(10000),
	}}
	control := testDB(t)
	r := NewRouter(control, Options{
		Catalog:  catalog,
		OpenPool: func(string) (*gorm.DB, error) { return testDB(t), nil },
	}).(*router)
	t.Cleanup(r.Close)

	for i := 0; i < 3; i++ {
		_, err := r.ForTenant(t.Context(), 10000)
		require.NoError(t, err)
	}
	require.Equal(t, 1, catalog.storeCalls)

	// A disable must reach the next request after Invalidate.
	catalog.store = activeStore(10000)
	catalog.store.Status = types.DataStoreDisabled
	r.Invalidate(10000)
	_, err := r.ForTenant(t.Context(), 10000)
	require.ErrorIs(t, err, ErrDisabled)
	require.Equal(t, 2, catalog.storeCalls)
}

// A store read that started before a Disable+Invalidate must not write its
// stale "active" row back: the next request on this replica sees the disable.
func TestRouterInvalidateWinsOverInFlightCatalogRead(t *testing.T) {
	catalog := &pausingStoreCatalog{
		fakeCatalog: fakeCatalog{mode: types.KnowledgeDataPlaneDedicated, store: activeStore(10000)},
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	r := NewRouter(testDB(t), Options{
		Catalog:  catalog,
		OpenPool: func(string) (*gorm.DB, error) { return testDB(t), nil },
	}).(*router)
	t.Cleanup(r.Close)

	done := make(chan error, 1)
	go func() {
		_, err := r.ForTenant(context.Background(), 10000)
		done <- err
	}()
	<-catalog.entered
	disabled := activeStore(10000)
	disabled.Status = types.DataStoreDisabled
	catalog.mu.Lock()
	catalog.store = disabled
	catalog.mu.Unlock()
	r.Invalidate(10000)
	close(catalog.release)
	require.NoError(t, <-done, "the in-flight request finishes on what it read")

	_, err := r.ForTenant(context.Background(), 10000)
	require.ErrorIs(t, err, ErrDisabled, "the stale read must not outlive the invalidation")
}

// pausingStoreCatalog blocks the first Store read until released.
type pausingStoreCatalog struct {
	fakeCatalog
	mu      sync.Mutex
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (c *pausingStoreCatalog) Store(ctx context.Context, tenantID uint64) (*types.TenantDataStore, error) {
	c.mu.Lock()
	store := c.store
	c.mu.Unlock()
	first := false
	c.once.Do(func() { first = true })
	if first {
		close(c.entered)
		<-c.release
	}
	return store, nil
}

type countingStoreCatalog struct {
	fakeCatalog
	storeCalls int
}

func (c *countingStoreCatalog) Store(ctx context.Context, tenantID uint64) (*types.TenantDataStore, error) {
	c.storeCalls++
	return c.fakeCatalog.Store(ctx, tenantID)
}

// A failed dial is remembered for failTTL: an unreachable database costs one
// connect attempt per window, not one per request. Expiry, another DSN and an
// invalidation each dial again, and a successful dial forgets the failure.
func TestPoolCacheRemembersFailedDial(t *testing.T) {
	var opens atomic.Int32
	var fail atomic.Bool
	fail.Store(true)
	dialErr := errors.New("connection refused")
	cache := newPoolCache(func(string) (*gorm.DB, error) {
		opens.Add(1)
		if fail.Load() {
			return nil, dialErr
		}
		return testDB(t), nil
	}, nil)
	t.Cleanup(cache.close)
	now := time.Now()
	cache.now = func() time.Time { return now }
	cache.failTTL = 5 * time.Second

	_, err := cache.get(1, "dsn")
	require.ErrorIs(t, err, dialErr)
	_, err = cache.get(1, "dsn")
	require.ErrorIs(t, err, dialErr)
	require.Equal(t, int32(1), opens.Load(), "the second request reuses the remembered failure")

	_, err = cache.get(1, "other-dsn")
	require.ErrorIs(t, err, dialErr)
	require.Equal(t, int32(2), opens.Load(), "another DSN dials again")

	cache.invalidate(1)
	_, err = cache.get(1, "dsn")
	require.ErrorIs(t, err, dialErr)
	require.Equal(t, int32(3), opens.Load(), "an invalidation dials again")

	_, err = cache.get(2, "dsn")
	require.ErrorIs(t, err, dialErr)
	require.Equal(t, int32(4), opens.Load(), "failures are per tenant")

	now = now.Add(6 * time.Second)
	fail.Store(false)
	db, err := cache.get(1, "dsn")
	require.NoError(t, err)
	require.NotNil(t, db)
	require.Equal(t, int32(5), opens.Load(), "an expired failure dials again")
}
