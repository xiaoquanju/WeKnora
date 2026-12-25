package dataplane

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type fakeCatalog struct {
	mode  types.KnowledgeDataPlaneMode
	store *types.TenantDataStore
	err   error
	calls int
}

func (c *fakeCatalog) Mode(context.Context, uint64) (types.KnowledgeDataPlaneMode, error) {
	c.calls++
	if c.err != nil {
		return "", c.err
	}
	return c.mode.Normalize(), nil
}

func (c *fakeCatalog) Store(context.Context, uint64) (*types.TenantDataStore, error) {
	if c.err != nil {
		return nil, c.err
	}
	if c.store == nil {
		return nil, ErrStoreMissing
	}
	return c.store, nil
}

func testDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	return db
}

func activeStore(tenantID uint64) *types.TenantDataStore {
	return &types.TenantDataStore{
		TenantID: tenantID,
		Status:   types.DataStoreActive,
		ConnectionConfig: types.ConnectionConfig{
			Host:     "127.0.0.1",
			Port:     5432,
			Username: "weknora",
			Password: "secret",
			Database: "kb_10000",
		},
	}
}

func newTestRouter(t *testing.T, catalog *fakeCatalog) (*router, *gorm.DB, *int) {
	t.Helper()
	control := testDB(t)
	opens := 0
	r := NewRouter(control, Options{
		Catalog: catalog,
		OpenPool: func(string) (*gorm.DB, error) {
			opens++
			return testDB(t), nil
		},
	}).(*router)
	t.Cleanup(r.Close)
	return r, control, &opens
}

func TestRegisterInvalidationHook(t *testing.T) {
	catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneShared}
	r, _, _ := newTestRouter(t, catalog)
	var notified []uint64
	RegisterInvalidationHook(r, func(tenantID uint64) { notified = append(notified, tenantID) })
	RegisterInvalidationHook(r, nil)
	RegisterInvalidationHook(nil, nil)

	r.Invalidate(10000)
	require.Equal(t, []uint64{10000}, notified)
}

func TestRouterSharedModeUsesControlPlane(t *testing.T) {
	catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneShared}
	r, control, opens := newTestRouter(t, catalog)

	db, err := r.ForTenant(context.Background(), 10000)
	require.NoError(t, err)
	require.Same(t, control, db)
	require.Equal(t, 0, *opens)

	db, dedicated, err := r.Dedicated(context.Background(), 10000)
	require.NoError(t, err)
	require.False(t, dedicated)
	require.Same(t, control, db)
}

func TestRouterDedicatedModeUsesTenantPool(t *testing.T) {
	catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneDedicated, store: activeStore(10000)}
	r, control, opens := newTestRouter(t, catalog)

	db, err := r.ForTenant(context.Background(), 10000)
	require.NoError(t, err)
	require.NotSame(t, control, db)
	require.Equal(t, 1, *opens)

	// Same tenant reuses the pool; mode lookup is cached too.
	db2, err := r.ForTenant(context.Background(), 10000)
	require.NoError(t, err)
	require.NotSame(t, control, db2)
	require.Equal(t, 1, *opens)
	require.Equal(t, 1, catalog.calls)

	db3, dedicated, err := r.Dedicated(context.Background(), 10000)
	require.NoError(t, err)
	require.True(t, dedicated)
	require.NotNil(t, db3)
}

func TestRouterRoutesByRoutableIDs(t *testing.T) {
	catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneDedicated, store: activeStore(10000)}
	r, control, opens := newTestRouter(t, catalog)
	ctx := context.Background()

	knowledgeID := dataplaneid.NewKnowledgeID(10000)
	db, tenantID, err := r.ForKnowledgeID(ctx, knowledgeID)
	require.NoError(t, err)
	require.Equal(t, uint64(10000), tenantID)
	require.NotSame(t, control, db)
	require.Equal(t, 1, *opens)

	chunkID := dataplaneid.NewChunkID(10000)
	db, tenantID, err = r.ForChunkID(ctx, chunkID)
	require.NoError(t, err)
	require.Equal(t, uint64(10000), tenantID)
	require.NotSame(t, control, db)
	require.Equal(t, 1, *opens)

	// A legacy UUID has no tenant encoding: fall back to the shared control DB.
	db, tenantID, err = r.ForKnowledgeID(ctx, uuid.New().String())
	require.NoError(t, err)
	require.Same(t, control, db)
	require.Zero(t, tenantID)

	// A chunk-shaped ID must not be accepted as a knowledge ID.
	db, tenantID, err = r.ForKnowledgeID(ctx, chunkID)
	require.NoError(t, err)
	require.Same(t, control, db)
	require.Zero(t, tenantID)
}

func TestRouterRejectsUnreadyAndDisabledPlanes(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		status types.TenantDataStoreStatus
		want   error
	}{
		{"preparing", types.DataStorePreparing, ErrNotReady},
		{"failed", types.DataStoreFailed, ErrNotReady},
		{"disabled", types.DataStoreDisabled, ErrDisabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := activeStore(10000)
			store.Status = tc.status
			catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneDedicated, store: store}
			r, _, opens := newTestRouter(t, catalog)
			_, err := r.ForTenant(ctx, 10000)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 0, *opens)
		})
	}

	t.Run("missing store", func(t *testing.T) {
		catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneDedicated}
		r, _, _ := newTestRouter(t, catalog)
		_, err := r.ForTenant(ctx, 10000)
		require.ErrorIs(t, err, ErrStoreMissing)
	})

	t.Run("unknown tenant", func(t *testing.T) {
		catalog := &fakeCatalog{err: fmt.Errorf("wrapped: %w", ErrTenantNotFound)}
		r, _, _ := newTestRouter(t, catalog)
		_, err := r.ForTenant(ctx, 10000)
		require.True(t, errors.Is(err, ErrTenantNotFound))
	})
}

func TestRouterInvalidateDropsModeAndPool(t *testing.T) {
	catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneDedicated, store: activeStore(10000)}
	r, _, opens := newTestRouter(t, catalog)
	ctx := context.Background()

	_, err := r.ForTenant(ctx, 10000)
	require.NoError(t, err)
	r.Invalidate(10000)
	_, err = r.ForTenant(ctx, 10000)
	require.NoError(t, err)
	require.Equal(t, 2, *opens)
	require.Equal(t, 2, catalog.calls)
}

func TestModeCacheExpiry(t *testing.T) {
	catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneShared}
	r, _, _ := newTestRouter(t, catalog)
	now := time.Now()
	r.now = func() time.Time { return now }
	r.modeTTL = time.Second

	_, err := r.Mode(context.Background(), 1)
	require.NoError(t, err)
	_, err = r.Mode(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, catalog.calls)

	now = now.Add(2 * time.Second)
	_, err = r.Mode(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 2, catalog.calls)
}

func TestPoolCacheLRUAndIdleTTL(t *testing.T) {
	opens := 0
	var evicted []uint64
	cache := newPoolCache(func(string) (*gorm.DB, error) {
		opens++
		return testDB(t), nil
	}, func(tenantID uint64) { evicted = append(evicted, tenantID) })
	cache.maxPools = 2
	cache.idleTTL = time.Minute
	now := time.Now()
	cache.now = func() time.Time { return now }

	_, err := cache.get(1, "dsn-1")
	require.NoError(t, err)
	_, err = cache.get(2, "dsn-2")
	require.NoError(t, err)
	require.Equal(t, 2, cache.len())

	// Access tenant 1 so tenant 2 becomes LRU.
	_, err = cache.get(1, "dsn-1")
	require.NoError(t, err)
	require.Equal(t, 2, opens)

	// Budget forces eviction of the least recently used pool.
	_, err = cache.get(3, "dsn-3")
	require.NoError(t, err)
	require.Equal(t, 3, opens)
	require.Equal(t, 2, cache.len())

	// A rotated connection config replaces that tenant's pool.
	_, err = cache.get(3, "dsn-3-new")
	require.NoError(t, err)
	require.Equal(t, 4, opens)

	now = now.Add(2 * time.Minute)
	_, err = cache.get(4, "dsn-4")
	require.NoError(t, err)
	require.Equal(t, 1, cache.len(), "idle pools must expire on access")

	// Every closed handle must notify derived caches (per-tenant retriever
	// engines), otherwise they keep using a closed connection.
	require.NotEmpty(t, evicted)
	require.Contains(t, evicted, uint64(2), "LRU eviction must notify")
	require.Contains(t, evicted, uint64(3), "DSN rotation must notify")

	cache.close()
	require.Equal(t, 0, cache.len())
}

func TestGORMDSNAndMigrateURL(t *testing.T) {
	cfg := types.ConnectionConfig{
		Host:     "kb-pg.internal",
		Port:     6432,
		Username: "weknora",
		Password: "p@ss word",
		Database: "kb_10000",
		SSLMode:  "require",
	}
	dsn, err := GORMDSN(cfg)
	require.NoError(t, err)
	require.Contains(t, dsn, "host=kb-pg.internal")
	require.Contains(t, dsn, "port=6432")
	require.Contains(t, dsn, "dbname=kb_10000")
	require.Contains(t, dsn, "sslmode=require")

	url, err := MigrateURL(cfg)
	require.NoError(t, err)
	require.Contains(t, url, "app.skip_embedding%3Dfalse")
	require.Contains(t, url, "sslmode=require")

	_, err = GORMDSN(types.ConnectionConfig{Host: "kb-pg.internal"})
	require.Error(t, err)
	_, err = GORMDSN(types.ConnectionConfig{Host: "kb-pg.internal", Username: "u", Database: "d", SSLMode: "bogus"})
	require.Error(t, err)
}

func TestRouterRoutesWikiPageAndTagIDs(t *testing.T) {
	catalog := &fakeCatalog{mode: types.KnowledgeDataPlaneDedicated, store: activeStore(10000)}
	r, control, opens := newTestRouter(t, catalog)
	ctx := context.Background()

	wikiID := dataplaneid.NewWikiPageID(10000)
	db, tenantID, err := r.ForWikiPageID(ctx, wikiID)
	require.NoError(t, err)
	require.Equal(t, uint64(10000), tenantID)
	require.NotSame(t, control, db)

	tagID := dataplaneid.NewTagID(10000)
	db, tenantID, err = r.ForTagID(ctx, tagID)
	require.NoError(t, err)
	require.Equal(t, uint64(10000), tenantID)
	require.NotSame(t, control, db)
	require.Equal(t, 1, *opens)

	// Wrong family and legacy UUIDs stay on the control plane.
	db, tenantID, err = r.ForTagID(ctx, wikiID)
	require.NoError(t, err)
	require.Same(t, control, db)
	require.Zero(t, tenantID)
	db, tenantID, err = r.ForWikiPageID(ctx, uuid.New().String())
	require.NoError(t, err)
	require.Same(t, control, db)
	require.Zero(t, tenantID)
}
