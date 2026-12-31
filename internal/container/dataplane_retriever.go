package container

import (
	"context"
	"fmt"
	"sync"

	postgresRepo "github.com/Tencent/WeKnora/internal/application/repository/retriever/postgres"
	"github.com/Tencent/WeKnora/internal/application/service/retriever"
	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
)

// maxResolveAttempts bounds the rebuild loop. A tenant whose plane keeps being
// invalidated (a disable/enable flap) fails closed instead of spinning.
const maxResolveAttempts = 3

// cachedDataPlaneEngine records the invalidation state an engine was built
// under. Router invalidation closes the pool the engine's handle came from, so
// an engine built before an invalidation must neither be cached nor returned.
type cachedDataPlaneEngine struct {
	engine        *retriever.CompositeRetrieveEngine
	invalidations uint64
	epoch         uint64
}

// dataPlaneRetrieverRegistry caches one Postgres retriever per dedicated
// tenant, built on the same GORM handle the data plane router owns. Shared
// tenants resolve to nil so the existing env-store / RETRIEVE_DRIVER flow is
// untouched.
type dataPlaneRetrieverRegistry struct {
	router dataplane.Router

	mu      sync.Mutex
	engines map[uint64]cachedDataPlaneEngine
	// invalidations counts per-tenant cache invalidations, so a build that
	// started before one of them is dropped instead of cached.
	invalidations map[uint64]uint64
	// epoch is bumped by Clear, which invalidates every tenant at once.
	epoch uint64
}

func (r *dataPlaneRetrieverRegistry) Resolve(
	ctx context.Context, tenantID uint64,
) (*retriever.CompositeRetrieveEngine, error) {
	for attempt := 0; attempt < maxResolveAttempts; attempt++ {
		// Sample the invalidation state BEFORE resolving the handle: an engine
		// may only be cached under the generation its pool was obtained in.
		// Sampling afterwards would let an invalidation that landed in between
		// hide an engine built on the pool it just retired, and that entry
		// would then be served until the pool's grace period closes it.
		r.mu.Lock()
		invalidations, epoch := r.invalidations[tenantID], r.epoch
		cached, hit := r.engines[tenantID]
		r.mu.Unlock()
		if hit && cached.isCurrent(invalidations, epoch) {
			return cached.engine, nil
		}

		db, dedicated, err := r.router.Dedicated(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		if !dedicated {
			return nil, nil
		}
		engine, err := buildDataPlaneEngine(db, tenantID)
		if err != nil {
			return nil, err
		}

		r.mu.Lock()
		if r.invalidations[tenantID] != invalidations || r.epoch != epoch {
			r.mu.Unlock()
			// The pool this engine was built on may already be closed. Loop
			// again: the next iteration re-samples and re-resolves the handle
			// instead of handing out a stale engine or caching it.
			continue
		}
		if cached, ok := r.engines[tenantID]; ok && cached.isCurrent(invalidations, epoch) {
			r.mu.Unlock()
			return cached.engine, nil
		}
		if r.engines == nil {
			r.engines = make(map[uint64]cachedDataPlaneEngine)
		}
		r.engines[tenantID] = cachedDataPlaneEngine{
			engine: engine, invalidations: invalidations, epoch: epoch,
		}
		r.mu.Unlock()
		return engine, nil
	}
	return nil, fmt.Errorf("dedicated retriever for tenant %d kept being invalidated", tenantID)
}

func (c cachedDataPlaneEngine) isCurrent(invalidations, epoch uint64) bool {
	return c.invalidations == invalidations && c.epoch == epoch
}

func buildDataPlaneEngine(db *gorm.DB, tenantID uint64) (*retriever.CompositeRetrieveEngine, error) {
	// Detach the request context: the engine outlives the resolving request.
	handle := db.Session(&gorm.Session{Context: context.Background()})
	repo := postgresRepo.NewPostgresRetrieveEngineRepository(handle)
	svc := retriever.NewKVHybridRetrieveEngine(repo, types.PostgresRetrieverEngineType)
	engine, err := retriever.NewCompositeRetrieveEngineForService(svc)
	if err != nil {
		return nil, fmt.Errorf("build dedicated retriever for tenant %d: %w", tenantID, err)
	}
	return engine, nil
}

// Invalidate drops the cached engine for one tenant. Router invalidation
// already closes the underlying pool, so a stale engine must not survive it —
// and a build that is still in flight must not be cached after it.
func (r *dataPlaneRetrieverRegistry) Invalidate(tenantID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.invalidations == nil {
		r.invalidations = make(map[uint64]uint64)
	}
	r.invalidations[tenantID]++
	delete(r.engines, tenantID)
}

func (r *dataPlaneRetrieverRegistry) Clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.epoch++
	r.engines = nil
}

// registerDataPlaneRetrieverResolver installs the resolver into the retriever
// factory. A resolver error fails closed so an unavailable dedicated plane can
// never silently search the control-plane embeddings.
//
// Shutdown keeps the resolver installed and only drops the cached engines.
// Uninstalling it would make a request still in flight read "no dedicated
// plane" and search the shared store in place of a dedicated tenant's; with the
// router closed, a dedicated tenant's resolve fails instead.
func registerDataPlaneRetrieverResolver(router dataplane.Router, cleaner interfaces.ResourceCleaner) {
	if router == nil {
		// No data plane in this process: make sure no resolver from an
		// earlier container (tests build several) is left behind.
		retriever.SetDataPlaneEngineResolver(nil)
		return
	}
	registry := &dataPlaneRetrieverRegistry{router: router}
	dataplane.RegisterInvalidationHook(router, registry.Invalidate)
	retriever.SetDataPlaneEngineResolver(registry.Resolve)
	if cleaner != nil {
		cleaner.RegisterWithName("DataPlaneRetriever", func() error {
			registry.Clear()
			return nil
		})
	}
}
