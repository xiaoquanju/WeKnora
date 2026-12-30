package retriever

import (
	"context"
	"errors"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

func withDataPlaneResolver(t *testing.T, fn func(context.Context, uint64) (*CompositeRetrieveEngine, error)) {
	t.Helper()
	SetDataPlaneEngineResolver(fn)
	t.Cleanup(func() { SetDataPlaneEngineResolver(nil) })
}

func TestCreateRetrieveEngineForKBPrefersDedicatedDataPlane(t *testing.T) {
	engine, err := NewCompositeRetrieveEngineForService(&fakeEngine{
		engineType: types.PostgresRetrieverEngineType,
		support:    []types.RetrieverType{types.KeywordsRetrieverType, types.VectorRetrieverType},
	})
	require.NoError(t, err)
	require.True(t, engine.SupportRetriever(types.VectorRetrieverType))

	calls := 0
	withDataPlaneResolver(t, func(_ context.Context, tenantID uint64) (*CompositeRetrieveEngine, error) {
		calls++
		require.Equal(t, uint64(10000), tenantID)
		return engine, nil
	})

	// No TenantInfo in ctx and no registry: the dedicated plane must win before
	// either of the legacy fallbacks is consulted.
	got, err := CreateRetrieveEngineForKB(context.Background(), nil, nil, 10000, nil)
	require.NoError(t, err)
	require.Same(t, engine, got)
	require.Equal(t, 1, calls)

	// Async payload variant uses the same rule.
	got, err = CreateRetrieveEngineFromPayload(context.Background(), nil, nil, 10000, nil, nil)
	require.NoError(t, err)
	require.Same(t, engine, got)
	require.Equal(t, 2, calls)
}

func TestCreateRetrieveEngineForKBFailsClosedOnResolverError(t *testing.T) {
	sentinel := errors.New("dedicated plane unavailable")
	withDataPlaneResolver(t, func(context.Context, uint64) (*CompositeRetrieveEngine, error) {
		return nil, sentinel
	})
	_, err := CreateRetrieveEngineForKB(context.Background(), nil, nil, 10000, nil)
	require.ErrorIs(t, err, sentinel)

	_, err = CreateRetrieveEngineFromPayload(context.Background(), nil, nil, 10000, nil, nil)
	require.ErrorIs(t, err, sentinel)
}

func TestCreateRetrieveEngineForKBSharedTenantKeepsLegacyPath(t *testing.T) {
	withDataPlaneResolver(t, func(context.Context, uint64) (*CompositeRetrieveEngine, error) {
		return nil, nil
	})
	_, err := CreateRetrieveEngineForKB(context.Background(), nil, nil, 10000, nil)
	require.ErrorIs(t, err, ErrTenantInfoMissing)
}

func TestCreateRetrieveEngineForKBExplicitStoreChecksOwnershipFirst(t *testing.T) {
	withDataPlaneResolver(t, func(context.Context, uint64) (*CompositeRetrieveEngine, error) {
		t.Fatal("resolver must not run before the store binding is verified")
		return nil, nil
	})
	storeID := "store-1"
	_, err := CreateRetrieveEngineForKB(context.Background(), nil, &fakeOwnership{}, 10000, &storeID)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrTenantInfoMissing)
}

func TestNewCompositeRetrieveEngineForServiceRejectsEmptyEngine(t *testing.T) {
	_, err := NewCompositeRetrieveEngineForService(nil)
	require.Error(t, err)
	_, err = NewCompositeRetrieveEngineForService(&fakeEngine{engineType: types.PostgresRetrieverEngineType})
	require.Error(t, err)
}

// A KB bound to a Postgres store that uses the server's own database must
// follow a dedicated workspace onto its plane: the "server database" of an
// isolated workspace is its own PostgreSQL, not the shared control plane. An
// external store (Elasticsearch, Qdrant, ...) keeps its own endpoint.
func TestStoreBoundServerDatabaseFollowsDedicatedPlane(t *testing.T) {
	planeEngine, err := NewCompositeRetrieveEngineForService(&fakeEngine{
		engineType: types.PostgresRetrieverEngineType,
		support:    []types.RetrieverType{types.KeywordsRetrieverType, types.VectorRetrieverType},
	})
	require.NoError(t, err)
	withDataPlaneResolver(t, func(context.Context, uint64) (*CompositeRetrieveEngine, error) {
		return planeEngine, nil
	})

	sharedPG := &fakeEngine{
		engineType: types.PostgresRetrieverEngineType,
		support:    []types.RetrieverType{types.KeywordsRetrieverType, types.VectorRetrieverType},
	}
	es := &fakeEngine{
		engineType: types.ElasticsearchRetrieverEngineType,
		support:    []types.RetrieverType{types.KeywordsRetrieverType, types.VectorRetrieverType},
	}
	registry := registryWithStores(t, map[string]*fakeEngine{"pg": sharedPG, "es": es}, nil)
	ownership := &fakeOwnership{owned: map[string]uint64{"pg": 10000, "es": 10000}}

	pgID := "pg"
	got, err := CreateRetrieveEngineForKB(context.Background(), registry, ownership, 10000, &pgID)
	require.NoError(t, err)
	require.Same(t, planeEngine, got)

	esID := "es"
	got, err = CreateRetrieveEngineForKB(context.Background(), registry, ownership, 10000, &esID)
	require.NoError(t, err)
	require.NotSame(t, planeEngine, got)
	require.Same(t, es, got.engineInfos[0].retrieveEngine)
}
