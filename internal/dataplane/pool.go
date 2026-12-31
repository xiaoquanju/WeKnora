package dataplane

import (
	"container/list"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/Tencent/WeKnora/internal/database"
	"golang.org/x/sync/singleflight"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const (
	// The cap bounds the worst case, not the steady state: a pool costs about
	// 90 KB with no connections, and its idle connections (about 400 KB each,
	// mostly the pgx statement cache) close after five minutes. A cap below
	// the number of active dedicated tenants would make the LRU evict and
	// re-dial pools that are still in use.
	defaultMaxPools = 100
	defaultIdleTTL  = 30 * time.Minute
	// A dedicated plane shares a global connection budget with the control
	// plane, so a single tenant cannot exhaust the PostgreSQL server.
	defaultMaxOpenConnsPerPool = 10
	defaultMaxIdleConnsPerPool = 2
	// A dial to an unreachable tenant database must fail fast instead of
	// holding every caller of that tenant for the OS TCP timeout.
	defaultConnectTimeout = 5 * time.Second
	// statement_timeout bounds one tenant's runaway query on its own plane.
	defaultStatementTimeout = 120 * time.Second
	// retireGraceSlack is added on top of the statement timeout before an
	// evicted handle is closed, so a statement that started just before the
	// eviction can still finish on it.
	retireGraceSlack = 30 * time.Second
)

// errPoolCacheClosed is returned to callers that race a router shutdown.
var errPoolCacheClosed = errors.New("dataplane: router is closed")

// PoolLimits are the per-tenant connection limits of a dedicated plane. They
// are the knob that keeps one tenant's load inside its own budget.
type PoolLimits struct {
	MaxOpenConns     int
	MaxIdleConns     int
	ConnectTimeout   time.Duration
	StatementTimeout time.Duration
}

// poolLimitsFromEnv reads DATA_PLANE_MAX_OPEN_CONNS, DATA_PLANE_MAX_IDLE_CONNS,
// DATA_PLANE_CONNECT_TIMEOUT_SEC and DATA_PLANE_STATEMENT_TIMEOUT_SEC.
// DATA_PLANE_STATEMENT_TIMEOUT_SEC=0 disables the statement timeout.
func poolLimitsFromEnv() PoolLimits {
	limits := PoolLimits{
		MaxOpenConns:     envInt("DATA_PLANE_MAX_OPEN_CONNS", defaultMaxOpenConnsPerPool),
		MaxIdleConns:     envInt("DATA_PLANE_MAX_IDLE_CONNS", defaultMaxIdleConnsPerPool),
		ConnectTimeout:   envDurationSeconds("DATA_PLANE_CONNECT_TIMEOUT_SEC", defaultConnectTimeout),
		StatementTimeout: defaultStatementTimeout,
	}
	if raw, ok := os.LookupEnv("DATA_PLANE_STATEMENT_TIMEOUT_SEC"); ok {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			limits.StatementTimeout = time.Duration(n) * time.Second
		}
	}
	if limits.MaxIdleConns > limits.MaxOpenConns {
		limits.MaxIdleConns = limits.MaxOpenConns
	}
	return limits
}

// retireGrace is how long an evicted handle stays open for its last users.
func (l PoolLimits) retireGrace() time.Duration {
	return l.StatementTimeout + retireGraceSlack
}

type poolEntry struct {
	tenantID uint64
	dsn      string
	db       *gorm.DB
	lastUsed time.Time
	elem     *list.Element
}

// poolCache is an LRU cache of per-tenant GORM handles with an idle TTL.
//
// Two properties keep one tenant from affecting the others:
//   - A new pool is dialled outside the cache lock (one dial per tenant and
//     DSN via singleflight), so a slow or unreachable tenant database only
//     blocks callers of that tenant.
//   - An evicted handle is retired, not closed: it leaves the cache at once
//     but stays open for a grace period, so a request that obtained it just
//     before an LRU eviction does not fail with "database is closed".
//
// Expiry and eviction happen on access; the only timers are the retirement
// closes, which close() flushes.
type poolCache struct {
	mu       sync.Mutex
	entries  map[uint64]*poolEntry
	lru      *list.List // front = most recently used
	maxPools int
	idleTTL  time.Duration
	open     func(dsn string) (*gorm.DB, error)
	now      func() time.Time
	// onEvict runs after the cache lock is released, for every tenant whose
	// handle was retired. Caches derived from a pool (per-tenant retriever
	// engines) must drop their entry in the same lifecycle event, otherwise
	// they keep using a handle that is about to close.
	onEvict func(tenantID uint64)

	dials singleflight.Group
	// grace is how long a retired handle stays open; <= 0 closes at once.
	grace    time.Duration
	retiring map[*gorm.DB]*time.Timer
	closed   bool
	// generations counts per-tenant invalidations. It is the single
	// invalidation clock of the data plane: the router samples it before it
	// reads the catalog, and neither a cached routing decision nor a dialled
	// pool is installed once the tenant's generation has moved on.
	generations map[uint64]uint64
	// failures remembers the last failed dial per tenant for failTTL, so an
	// unreachable database costs one connect timeout per window instead of
	// one per request. A new generation (Router.Invalidate) or another DSN
	// ignores the entry.
	failures map[uint64]dialFailure
	failTTL  time.Duration
}

// dialFailure is one remembered failed dial.
type dialFailure struct {
	dsn        string
	generation uint64
	at         time.Time
	err        error
}

// defaultDialFailureTTL is how long a failed dial is remembered. Override with
// DATA_PLANE_DIAL_FAILURE_TTL_SEC; 0 keeps the default.
const defaultDialFailureTTL = 5 * time.Second

func newPoolCache(open func(string) (*gorm.DB, error), onEvict func(uint64)) *poolCache {
	return &poolCache{
		entries:     make(map[uint64]*poolEntry),
		lru:         list.New(),
		maxPools:    envInt("DATA_PLANE_MAX_POOLS", defaultMaxPools),
		idleTTL:     envDurationMinutes("DATA_PLANE_POOL_IDLE_TTL_MIN", defaultIdleTTL),
		open:        open,
		now:         time.Now,
		onEvict:     onEvict,
		grace:       poolLimitsFromEnv().retireGrace(),
		retiring:    make(map[*gorm.DB]*time.Timer),
		failures:    make(map[uint64]dialFailure),
		failTTL:     envDurationSeconds("DATA_PLANE_DIAL_FAILURE_TTL_SEC", defaultDialFailureTTL),
		generations: make(map[uint64]uint64),
	}
}

func envInt(name string, fallback int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func envDurationMinutes(name string, fallback time.Duration) time.Duration {
	n := envInt(name, 0)
	if n == 0 {
		return fallback
	}
	return time.Duration(n) * time.Minute
}

func envDurationSeconds(name string, fallback time.Duration) time.Duration {
	n := envInt(name, 0)
	if n == 0 {
		return fallback
	}
	return time.Duration(n) * time.Second
}

func openPostgresGORM(dsn string) (*gorm.DB, error) {
	conn, err := openPoolDB(dsn)
	if err != nil {
		return nil, err
	}
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: conn}), &gorm.Config{
		NowFunc: func() time.Time { return time.Now().UTC() },
	})
	if err != nil {
		// gorm returns the ping error without closing the pool it was given.
		_ = conn.Close()
		return nil, fmt.Errorf("open dedicated knowledge data plane: %w", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("dedicated data plane handle: %w", err)
	}
	limits := poolLimitsFromEnv()
	sqlDB.SetMaxIdleConns(limits.MaxIdleConns)
	sqlDB.SetMaxOpenConns(limits.MaxOpenConns)
	sqlDB.SetConnMaxLifetime(10 * time.Minute)
	sqlDB.SetConnMaxIdleTime(5 * time.Minute)
	return db, nil
}

// expireLocked retires idle handles and returns their tenants.
func (c *poolCache) expireLocked(now time.Time) []uint64 {
	var evicted []uint64
	for elem := c.lru.Back(); elem != nil; {
		prev := elem.Prev()
		entry, ok := elem.Value.(*poolEntry)
		if ok && now.Sub(entry.lastUsed) >= c.idleTTL {
			evicted = append(evicted, c.removeLocked(entry))
		}
		elem = prev
	}
	return evicted
}

// removeLocked takes one handle out of the cache, retires it and returns the
// tenant it belonged to.
func (c *poolCache) removeLocked(entry *poolEntry) uint64 {
	c.lru.Remove(entry.elem)
	delete(c.entries, entry.tenantID)
	c.retireLocked(entry.db)
	return entry.tenantID
}

// retireLocked schedules db to close after the grace period. Idle connections
// are released immediately; in-flight users keep theirs until they finish.
func (c *poolCache) retireLocked(db *gorm.DB) {
	if db == nil {
		return
	}
	if c.grace <= 0 || c.closed {
		go func() { _ = database.CloseDB(db) }()
		return
	}
	if sqlDB, err := db.DB(); err == nil {
		sqlDB.SetMaxIdleConns(0)
	}
	c.retiring[db] = time.AfterFunc(c.grace, func() {
		c.mu.Lock()
		_, pending := c.retiring[db]
		delete(c.retiring, db)
		c.mu.Unlock()
		if pending {
			_ = database.CloseDB(db)
		}
	})
}

// notify runs the eviction hook outside the cache lock.
func (c *poolCache) notify(tenants []uint64) {
	if c.onEvict == nil {
		return
	}
	for _, tenantID := range tenants {
		c.onEvict(tenantID)
	}
}

// generation returns tenantID's invalidation generation.
func (c *poolCache) generation(tenantID uint64) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generations[tenantID]
}

// lookup returns the cached handle for (tenantID, dsn), touching its LRU slot.
func (c *poolCache) lookup(tenantID uint64, dsn string) (*gorm.DB, []uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	evicted := c.expireLocked(now)
	if entry, ok := c.entries[tenantID]; ok && entry.dsn == dsn {
		entry.lastUsed = now
		c.lru.MoveToFront(entry.elem)
		return entry.db, evicted
	}
	return nil, evicted
}

// get returns the handle for tenantID under its current generation.
func (c *poolCache) get(tenantID uint64, dsn string) (*gorm.DB, error) {
	return c.getAt(tenantID, dsn, c.generation(tenantID))
}

// getAt returns the handle for tenantID, reusing the cached pool when the DSN
// is unchanged. A changed connection config replaces the pool. generation is
// the tenant's generation observed before the caller read the DSN from the
// catalog; a dial for an older generation is never cached.
func (c *poolCache) getAt(tenantID uint64, dsn string, generation uint64) (*gorm.DB, error) {
	db, evicted := c.lookup(tenantID, dsn)
	c.notify(evicted)
	if db != nil {
		return db, nil
	}
	key := strconv.FormatUint(tenantID, 10) + "\x00" + dsn
	v, err, _ := c.dials.Do(key, func() (any, error) {
		// A caller that finished the same dial just before us installed it.
		db, evicted := c.lookup(tenantID, dsn)
		c.notify(evicted)
		if db != nil {
			return db, nil
		}
		if err := c.recentFailure(tenantID, dsn, generation); err != nil {
			return nil, err
		}
		db, err := c.open(dsn)
		if err != nil {
			c.rememberFailure(tenantID, dsn, generation, err)
			return nil, err
		}
		c.rememberFailure(tenantID, dsn, generation, nil)
		return c.install(tenantID, dsn, db, generation)
	})
	if err != nil {
		return nil, err
	}
	return v.(*gorm.DB), nil
}

// recentFailure returns the error of a dial that failed within failTTL for the
// same DSN and generation.
func (c *poolCache) recentFailure(tenantID uint64, dsn string, generation uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	f, ok := c.failures[tenantID]
	if !ok || f.dsn != dsn || f.generation != generation || c.now().Sub(f.at) >= c.failTTL {
		return nil
	}
	return f.err
}

// rememberFailure records a failed dial; a nil err (a successful dial) forgets it.
func (c *poolCache) rememberFailure(tenantID uint64, dsn string, generation uint64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		delete(c.failures, tenantID)
		return
	}
	c.failures[tenantID] = dialFailure{dsn: dsn, generation: generation, at: c.now(), err: err}
}

// install caches a freshly dialled handle, retiring the pool it replaces and
// the least recently used pools beyond the budget.
//
// generation is the tenant's generation observed before the dial. When the
// tenant was invalidated while the dial was in flight, the handle still serves
// the callers that are waiting for it but is retired at once instead of being
// cached: the next request must re-read the catalog and dial again.
func (c *poolCache) install(tenantID uint64, dsn string, db *gorm.DB, generation uint64) (*gorm.DB, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = database.CloseDB(db)
		return nil, errPoolCacheClosed
	}
	if c.generations[tenantID] != generation {
		c.retireLocked(db)
		c.mu.Unlock()
		return db, nil
	}
	var evicted []uint64
	if entry, ok := c.entries[tenantID]; ok {
		// Connection config rotated: drop the stale pool.
		evicted = append(evicted, c.removeLocked(entry))
	}
	for len(c.entries) >= c.maxPools {
		back := c.lru.Back()
		if back == nil {
			break
		}
		entry, ok := back.Value.(*poolEntry)
		if !ok {
			break
		}
		evicted = append(evicted, c.removeLocked(entry))
	}
	entry := &poolEntry{tenantID: tenantID, dsn: dsn, db: db, lastUsed: c.now()}
	entry.elem = c.lru.PushFront(entry)
	c.entries[tenantID] = entry
	c.mu.Unlock()
	c.notify(evicted)
	return db, nil
}

// invalidate drops a single tenant pool, used after a failed probe or a
// disabled data plane so the next request cannot reuse a dead connection.
// It does not notify: the caller (Router.Invalidate) runs the hooks itself so
// derived caches are dropped even when no pool was open.
func (c *poolCache) invalidate(tenantID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generations[tenantID]++
	delete(c.failures, tenantID)
	if entry, ok := c.entries[tenantID]; ok {
		c.removeLocked(entry)
	}
}

// close shuts every handle, including the ones still in their grace period.
func (c *poolCache) close() {
	c.mu.Lock()
	evicted := make([]uint64, 0, len(c.entries))
	var dbs []*gorm.DB
	for _, entry := range c.entries {
		c.lru.Remove(entry.elem)
		delete(c.entries, entry.tenantID)
		evicted = append(evicted, entry.tenantID)
		dbs = append(dbs, entry.db)
	}
	for db, timer := range c.retiring {
		timer.Stop()
		delete(c.retiring, db)
		dbs = append(dbs, db)
	}
	c.closed = true
	c.mu.Unlock()
	for _, db := range dbs {
		_ = database.CloseDB(db)
	}
	c.notify(evicted)
}

func (c *poolCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// retiringLen reports handles still open for their last users.
func (c *poolCache) retiringLen() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.retiring)
}
