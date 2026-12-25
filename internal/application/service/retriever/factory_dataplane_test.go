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

func TestCreateRetrieveEngineForKBExplicitStoreSkipsResolver(t *testing.T) {
	withDataPlaneResolver(t, func(context.Context, uint64) (*CompositeRetrieveEngine, error) {
		t.Fatal("resolver must not run for a KB with an explicit vector_store_id")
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
