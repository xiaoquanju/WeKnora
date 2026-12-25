// Package dataplane routes knowledge-plane reads and writes to the database
// that owns them. The control-plane database remains the authority for
// tenants, knowledge bases and permissions; dedicated tenants keep their
// knowledges/chunks/wiki/embeddings in a separate PostgreSQL.
//
// Routing is by tenant_id only. Knowledge and chunk IDs encode the tenant (see
// internal/dataplaneid), so there is no locator side-index and no double write.
package dataplane

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
)

var (
	// ErrTenantNotFound is returned when the control plane has no such tenant.
	ErrTenantNotFound = errors.New("dataplane: tenant not found")
	// ErrStoreMissing means a dedicated tenant has no tenant_data_stores row.
	ErrStoreMissing = errors.New("dataplane: dedicated data plane has no connection config")
	// ErrNotReady means the dedicated data plane has not finished provisioning.
	ErrNotReady = errors.New("dataplane: dedicated data plane is not active")
	// ErrDisabled means the dedicated data plane was intentionally disabled.
	ErrDisabled = errors.New("dataplane: dedicated data plane is disabled")
	// ErrNotDedicated means a connection was supplied for a shared tenant.
	ErrNotDedicated = errors.New("dataplane: tenant does not use a dedicated data plane")
	// ErrAlreadyConfigured means the dedicated plane already has a store row.
	ErrAlreadyConfigured = errors.New("dataplane: dedicated data plane is already configured")
	// ErrInvalidConfig means the connection config is incomplete or malformed.
	ErrInvalidConfig = errors.New("dataplane: invalid connection configuration")
	// ErrTenantNotReachable is interfaces.ErrDataPlaneTenantNotReachable.
	ErrTenantNotReachable = interfaces.ErrDataPlaneTenantNotReachable
)

// AccessPolicy decides whether the caller in ctx may reach tenantID's
// dedicated plane through a routable ID it supplied. It is consulted only
// after the cheap checks (own tenant, execution tenant, shared mode) passed
// over the request, so it may query the control plane.
type AccessPolicy func(ctx context.Context, tenantID uint64) (bool, error)

// Catalog reads the small, control-plane-only routing state.
type Catalog interface {
	Mode(ctx context.Context, tenantID uint64) (types.KnowledgeDataPlaneMode, error)
	Store(ctx context.Context, tenantID uint64) (*types.TenantDataStore, error)
}

// Router is an alias of the canonical interface used by repositories.
type Router = interfaces.DataPlaneRouter

type gormCatalog struct {
	db *gorm.DB

	storeTableOnce sync.Once
	hasStoreTable  bool
}

// ErrProvisioning means a shared tenant is being switched to a dedicated
// plane. Its knowledge plane is closed until the switch commits or fails, so
// no replica can still write rows to the control plane that the switch would
// strand there.
var ErrProvisioning = fmt.Errorf("%w (status=%s)", ErrNotReady, types.DataStorePreparing)

func (c *gormCatalog) Mode(ctx context.Context, tenantID uint64) (types.KnowledgeDataPlaneMode, error) {
	// Pluck into a slice: GORM's Scan into a named string type such as
	// KnowledgeDataPlaneMode fills the value but leaves RowsAffected at 0,
	// which read every existing tenant as "not found". NullString also
	// tolerates a NULL left by an older schema.
	var modes []sql.NullString
	if err := c.db.WithContext(ctx).Model(&types.Tenant{}).
		Where("id = ?", tenantID).
		Pluck("knowledge_data_plane_mode", &modes).Error; err != nil {
		return "", fmt.Errorf("read tenant data plane mode: %w", err)
	}
	if len(modes) == 0 {
		return "", ErrTenantNotFound
	}
	mode := types.KnowledgeDataPlaneMode(modes[0].String).Normalize()
	if mode == types.KnowledgeDataPlaneShared {
		preparing, err := c.preparing(ctx, tenantID)
		if err != nil {
			return "", err
		}
		if preparing {
			return "", ErrProvisioning
		}
	}
	return mode, nil
}

// preparing reports whether a shared tenant has a provisioning switch in
// flight. Databases that predate tenant_data_stores have no switches at all.
func (c *gormCatalog) preparing(ctx context.Context, tenantID uint64) (bool, error) {
	c.storeTableOnce.Do(func() {
		c.hasStoreTable = c.db.Migrator().HasTable(&types.TenantDataStore{})
	})
	if !c.hasStoreTable {
		return false, nil
	}
	var n int64
	if err := c.db.WithContext(ctx).Model(&types.TenantDataStore{}).
		Where("tenant_id = ? AND status = ?", tenantID, types.DataStorePreparing).
		Count(&n).Error; err != nil {
		return false, fmt.Errorf("read tenant data store status: %w", err)
	}
	return n > 0, nil
}

func (c *gormCatalog) Store(ctx context.Context, tenantID uint64) (*types.TenantDataStore, error) {
	var store types.TenantDataStore
	if err := c.db.WithContext(ctx).
		Where("tenant_id = ?", tenantID).
		First(&store).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrStoreMissing
		}
		return nil, fmt.Errorf("read tenant data store: %w", err)
	}
	return &store, nil
}

const modeCacheTTL = 30 * time.Second

type cachedMode struct {
	mode      types.KnowledgeDataPlaneMode
	expiresAt time.Time
}

type cachedStore struct {
	store     *types.TenantDataStore
	expiresAt time.Time
}

type router struct {
	control *gorm.DB
	catalog Catalog
	pools   *poolCache

	modeMu    sync.Mutex
	modeCache map[uint64]cachedMode
	modeTTL   time.Duration
	// storeCache keeps a dedicated tenant's store row for the mode TTL, so a
	// request does not pay a control-plane query just to find its pool.
	// Guarded by modeMu; dropped together with the mode on Invalidate.
	storeCache map[uint64]cachedStore
	// generations counts per-tenant invalidations (guarded by modeMu). A
	// catalog read that started before an Invalidate must not write its
	// result back afterwards, or the stale decision would outlive the
	// invalidation for a full TTL on this replica.
	generations map[uint64]uint64
	now         func() time.Time

	hooksMu sync.Mutex
	hooks   []func(uint64)

	policy AccessPolicy

	// kbTenants caches knowledge_base_id -> owning tenant. A KB never changes
	// owner, so entries never go stale; the map is only bounded in size.
	kbMu      sync.RWMutex
	kbTenants map[string]uint64
}

// maxCachedKnowledgeBases bounds kbTenants. Overflow drops the whole map:
// every entry is cheap to reload and never stale, so no LRU is needed.
const maxCachedKnowledgeBases = 100_000

// Options configures a Router. All fields are optional.
type Options struct {
	// Catalog overrides the control-plane loader (used by tests).
	Catalog Catalog
	// OpenPool overrides how a dedicated GORM handle is created (used by tests).
	OpenPool func(dsn string) (*gorm.DB, error)
	// ModeCacheTTL controls how long a shared/dedicated decision is cached.
	ModeCacheTTL time.Duration
	// AccessPolicy guards routable IDs supplied by external callers. Nil
	// disables the guard (single-tenant tools and tests).
	AccessPolicy AccessPolicy
}

// NewRouter builds a Router backed by the control-plane database.
func NewRouter(control *gorm.DB, opts Options) Router {
	catalog := opts.Catalog
	if catalog == nil {
		catalog = &gormCatalog{db: control}
	}
	open := opts.OpenPool
	if open == nil {
		open = openPostgresGORM
	}
	ttl := opts.ModeCacheTTL
	if ttl <= 0 {
		ttl = modeCacheTTL
	}
	r := &router{
		control:     control,
		catalog:     catalog,
		modeCache:   make(map[uint64]cachedMode),
		storeCache:  make(map[uint64]cachedStore),
		generations: make(map[uint64]uint64),
		modeTTL:     ttl,
		now:         time.Now,
		policy:      opts.AccessPolicy,
		kbTenants:   make(map[string]uint64),
	}
	// Pool eviction (LRU, idle TTL, DSN rotation) closes a handle, so every
	// derived cache must be dropped in the same event.
	r.pools = newPoolCache(open, r.runHooks)
	return r
}

// runHooks notifies every registered observer for one tenant.
func (r *router) runHooks(tenantID uint64) {
	r.hooksMu.Lock()
	hooks := append([]func(uint64){}, r.hooks...)
	r.hooksMu.Unlock()
	for _, hook := range hooks {
		hook(tenantID)
	}
}

func (r *router) Mode(ctx context.Context, tenantID uint64) (types.KnowledgeDataPlaneMode, error) {
	r.modeMu.Lock()
	if cached, ok := r.modeCache[tenantID]; ok && r.now().Before(cached.expiresAt) {
		r.modeMu.Unlock()
		return cached.mode, nil
	}
	generation := r.generations[tenantID]
	r.modeMu.Unlock()

	mode, err := r.catalog.Mode(ctx, tenantID)
	if err != nil {
		return "", err
	}
	r.modeMu.Lock()
	if r.generations[tenantID] == generation {
		r.modeCache[tenantID] = cachedMode{mode: mode, expiresAt: r.now().Add(r.modeTTL)}
	}
	r.modeMu.Unlock()
	return mode, nil
}

// store returns the tenant's store row, cached for the mode TTL.
func (r *router) store(ctx context.Context, tenantID uint64) (*types.TenantDataStore, error) {
	r.modeMu.Lock()
	if cached, ok := r.storeCache[tenantID]; ok && r.now().Before(cached.expiresAt) {
		r.modeMu.Unlock()
		return cached.store, nil
	}
	generation := r.generations[tenantID]
	r.modeMu.Unlock()
	store, err := r.catalog.Store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	r.modeMu.Lock()
	if r.generations[tenantID] == generation {
		r.storeCache[tenantID] = cachedStore{store: store, expiresAt: r.now().Add(r.modeTTL)}
	}
	r.modeMu.Unlock()
	return store, nil
}

func (r *router) Invalidate(tenantID uint64) {
	r.modeMu.Lock()
	r.generations[tenantID]++
	delete(r.modeCache, tenantID)
	delete(r.storeCache, tenantID)
	r.modeMu.Unlock()
	// The pool is retired before the hooks run, never after: a hook-first
	// order would let a concurrent rebuild pick up the old pool and cache an
	// engine on it under the new generation. In the gap below a derived cache
	// can still return an engine on the retiring handle, which stays open for
	// the grace period, so that request still completes.
	r.pools.invalidate(tenantID)
	// Derived caches must drop their entry even when no pool was open.
	r.runHooks(tenantID)
}

// RegisterInvalidationHook attaches a secondary cache observer to a Router
// built by NewRouter. Caches derived from the tenant pool (retriever engines)
// must be dropped in the same lifecycle event as the pool itself.
func RegisterInvalidationHook(r Router, hook func(uint64)) {
	concrete, ok := r.(*router)
	if !ok || hook == nil {
		return
	}
	concrete.hooksMu.Lock()
	concrete.hooks = append(concrete.hooks, hook)
	concrete.hooksMu.Unlock()
}

func (r *router) Close() {
	r.pools.close()
}

func (r *router) ForTenant(ctx context.Context, tenantID uint64) (*gorm.DB, error) {
	mode, err := r.Mode(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if mode == types.KnowledgeDataPlaneShared {
		return r.control, nil
	}
	store, err := r.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	switch store.Status {
	case types.DataStoreDisabled:
		return nil, ErrDisabled
	case types.DataStoreActive:
	default:
		return nil, fmt.Errorf("%w (status=%s)", ErrNotReady, store.Status)
	}
	dsn, err := GORMDSN(store.ConnectionConfig)
	if err != nil {
		return nil, err
	}
	db, err := r.pools.get(tenantID, dsn)
	if err != nil {
		return nil, err
	}
	return db.WithContext(ctx), nil
}

func (r *router) Dedicated(ctx context.Context, tenantID uint64) (*gorm.DB, bool, error) {
	mode, err := r.Mode(ctx, tenantID)
	if err != nil {
		return nil, false, err
	}
	if mode == types.KnowledgeDataPlaneShared {
		return r.control, false, nil
	}
	db, err := r.ForTenant(ctx, tenantID)
	return db, true, err
}

// ForKnowledgeID routes by the tenant encoded in the ID. Legacy UUIDs cannot
// resolve a tenant and therefore fall back to the control-plane database with
// tenantID=0; callers must treat that as "shared".
func (r *router) ForKnowledgeID(ctx context.Context, knowledgeID string) (*gorm.DB, uint64, error) {
	return r.forID(ctx, knowledgeID, dataplaneid.Knowledge)
}

// ForChunkID behaves like ForKnowledgeID for chunk IDs.
func (r *router) ForChunkID(ctx context.Context, chunkID string) (*gorm.DB, uint64, error) {
	return r.forID(ctx, chunkID, dataplaneid.Chunk)
}

// ForWikiPageID routes by the tenant encoded in a wiki page/folder/revision ID.
func (r *router) ForWikiPageID(ctx context.Context, wikiPageID string) (*gorm.DB, uint64, error) {
	return r.forID(ctx, wikiPageID, dataplaneid.WikiPage)
}

// ForTagID routes by the tenant encoded in a knowledge tag ID.
func (r *router) ForTagID(ctx context.Context, tagID string) (*gorm.DB, uint64, error) {
	return r.forID(ctx, tagID, dataplaneid.Tag)
}

func (r *router) forID(ctx context.Context, id string, kind dataplaneid.Kind) (*gorm.DB, uint64, error) {
	tenantID, ok := dataplaneid.TenantIDForKind(id, kind)
	if !ok {
		return r.control, 0, nil
	}
	db, err := r.ForRoutedTenant(ctx, tenantID)
	return db, tenantID, err
}

// ForRoutedTenant opens tenantID's plane for a tenant decoded from an ID. The
// tenant is chosen by whoever wrote the ID, so a request-originated context
// must first show it can reach that tenant; otherwise a crafted ID could open
// (and churn) any dedicated tenant's pool before authorization runs.
func (r *router) ForRoutedTenant(ctx context.Context, tenantID uint64) (*gorm.DB, error) {
	if err := r.checkReachable(ctx, tenantID); err != nil {
		return nil, err
	}
	return r.ForTenant(ctx, tenantID)
}

// checkReachable is a coarse pre-filter, not authorization: callers still
// check per-KB access on the rows they read. Background work carries no
// request marker and is never restricted.
func (r *router) checkReachable(ctx context.Context, tenantID uint64) error {
	if r.policy == nil || !types.DataPlaneIDGuardEnabled(ctx) {
		return nil
	}
	if tenantID == types.CallerFromContext(ctx).TenantID {
		return nil
	}
	if execution, ok := types.TenantIDFromContext(ctx); ok && execution == tenantID {
		return nil
	}
	mode, err := r.Mode(ctx, tenantID)
	if err != nil {
		return err
	}
	if mode != types.KnowledgeDataPlaneDedicated {
		// A shared tenant lives on the control plane: no pool is opened and
		// the lookup behaves exactly as before the data plane split.
		return nil
	}
	allowed, err := r.policy(ctx, tenantID)
	if err != nil {
		return fmt.Errorf("check data plane reachability of tenant %d: %w", tenantID, err)
	}
	if !allowed {
		return ErrTenantNotReachable
	}
	return nil
}

// ForKnowledgeBase routes by the tenant that owns kbID. A kb_id is as
// caller-supplied as a routable ID, so the same reachability guard applies.
func (r *router) ForKnowledgeBase(ctx context.Context, kbID string) (*gorm.DB, uint64, error) {
	tenantID, err := r.knowledgeBaseTenant(ctx, kbID)
	if err != nil {
		return nil, 0, err
	}
	if tenantID == 0 {
		return r.control, 0, nil
	}
	db, err := r.ForRoutedTenant(ctx, tenantID)
	return db, tenantID, err
}

// knowledgeBaseTenant returns the owner of kbID, or 0 when no such KB exists.
// Soft-deleted KBs still resolve: their cleanup must reach the plane that
// holds their rows.
func (r *router) knowledgeBaseTenant(ctx context.Context, kbID string) (uint64, error) {
	if kbID == "" {
		return 0, nil
	}
	r.kbMu.RLock()
	tenantID, ok := r.kbTenants[kbID]
	r.kbMu.RUnlock()
	if ok {
		return tenantID, nil
	}
	result := r.control.WithContext(ctx).Unscoped().Model(&types.KnowledgeBase{}).
		Select("tenant_id").
		Where("id = ?", kbID).
		Limit(1).
		Scan(&tenantID)
	if result.Error != nil {
		return 0, fmt.Errorf("resolve knowledge base owner: %w", result.Error)
	}
	if result.RowsAffected == 0 || tenantID == 0 {
		// A miss is not cached: the KB may be created after this lookup.
		return 0, nil
	}
	r.kbMu.Lock()
	if len(r.kbTenants) >= maxCachedKnowledgeBases {
		r.kbTenants = make(map[string]uint64)
	}
	r.kbTenants[kbID] = tenantID
	r.kbMu.Unlock()
	return tenantID, nil
}
