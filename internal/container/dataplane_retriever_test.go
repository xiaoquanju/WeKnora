package container

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/application/service/retriever"
	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type retrieverTestCatalog struct{}

func (retrieverTestCatalog) Mode(context.Context, uint64) (types.KnowledgeDataPlaneMode, error) {
	return types.KnowledgeDataPlaneShared, nil
}

func (retrieverTestCatalog) Store(context.Context, uint64) (*types.TenantDataStore, error) {
	return nil, dataplane.ErrStoreMissing
}

type dedicatedRetrieverCatalog struct{}

func (dedicatedRetrieverCatalog) Mode(context.Context, uint64) (types.KnowledgeDataPlaneMode, error) {
	return types.KnowledgeDataPlaneDedicated, nil
}

func (dedicatedRetrieverCatalog) Store(context.Context, uint64) (*types.TenantDataStore, error) {
	return &types.TenantDataStore{
		TenantID: 10000,
		Status:   types.DataStoreActive,
		ConnectionConfig: types.ConnectionConfig{
			Host: "127.0.0.1", Username: "u", Database: "d",
		},
	}, nil
}

func TestRouterInvalidationDropsCachedRetrieverEngine(t *testing.T) {
	control, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	rt := dataplane.NewRouter(control, dataplane.Options{Catalog: retrieverTestCatalog{}})
	t.Cleanup(rt.Close)

	registry := &dataPlaneRetrieverRegistry{router: rt}
	dataplane.RegisterInvalidationHook(rt, registry.Invalidate)
	registry.engines = map[uint64]cachedDataPlaneEngine{
		10000: {engine: &retriever.CompositeRetrieveEngine{}},
	}

	// Provision/reprobe/enable/disable all funnel through Router.Invalidate.
	rt.Invalidate(10000)
	_, ok := registry.engines[10000]
	require.False(t, ok, "a rotated or disabled pool must not leave a stale engine behind")
	require.Equal(t, uint64(1), registry.invalidations[10000])
}

// An engine recorded under an older invalidation state belongs to a pool that
// has since been closed, so it must never be treated as a cache hit.
func TestCachedEngineIsOnlyCurrentForItsOwnInvalidationState(t *testing.T) {
	cached := cachedDataPlaneEngine{invalidations: 1, epoch: 2}
	require.True(t, cached.isCurrent(1, 2))
	require.False(t, cached.isCurrent(2, 2), "a newer invalidation must invalidate the entry")
	require.False(t, cached.isCurrent(1, 3), "Clear must invalidate the entry")
}

// A request still in flight at shutdown must not lose the resolver and fall
// back to the shared engines in place of a dedicated tenant's plane.
func TestShutdownKeepsDedicatedRetrievalFailClosed(t *testing.T) {
	control, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	dedicated, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	rt := dataplane.NewRouter(control, dataplane.Options{
		Catalog:  dedicatedRetrieverCatalog{},
		OpenPool: func(string) (*gorm.DB, error) { return dedicated, nil },
	})
	cleaner := NewResourceCleaner()
	registerDataPlaneRetrieverResolver(rt, cleaner)
	t.Cleanup(func() { retriever.SetDataPlaneEngineResolver(nil) })

	ctx := context.Background()
	engine, err := retriever.CreateRetrieveEngineFromPayload(ctx, nil, nil, 10000, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, engine)

	require.Empty(t, cleaner.Cleanup(ctx))
	rt.Close()
	_, err = retriever.CreateRetrieveEngineFromPayload(ctx, nil, nil, 10000, nil, nil)
	require.Error(t, err, "a dedicated tenant must fail closed once the data plane is shut down")
}

func TestResolveRebuildsAfterInvalidation(t *testing.T) {
	control, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	dedicated, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	rt := dataplane.NewRouter(control, dataplane.Options{
		Catalog:  dedicatedRetrieverCatalog{},
		OpenPool: func(string) (*gorm.DB, error) { return dedicated, nil },
	})
	t.Cleanup(rt.Close)

	registry := &dataPlaneRetrieverRegistry{router: rt}
	ctx := context.Background()

	first, err := registry.Resolve(ctx, 10000)
	require.NoError(t, err)
	require.NotNil(t, first)

	second, err := registry.Resolve(ctx, 10000)
	require.NoError(t, err)
	require.Same(t, first, second, "an unchanged plane must reuse the cached engine")

	registry.Invalidate(10000)
	third, err := registry.Resolve(ctx, 10000)
	require.NoError(t, err)
	require.NotSame(t, first, third, "an invalidated plane must not hand out the old engine")
}
