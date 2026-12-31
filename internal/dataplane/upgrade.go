package dataplane

import (
	"context"
	"database/sql/driver"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"gorm.io/gorm"
)

// defaultUpgradeConcurrency is how many planes one replica migrates at once.
// Each plane is a separate database, usually on a separate server, so the
// work is network-bound and parallelizes well. The bound exists because
// several workspaces may share one user-provided PostgreSQL instance, and
// because each in-flight upgrade pins one control-plane connection for its
// claim (see claimUpgrade). Override with DATA_PLANE_UPGRADE_CONCURRENCY.
const defaultUpgradeConcurrency = 32

func upgradeConcurrency() int {
	return envInt("DATA_PLANE_UPGRADE_CONCURRENCY", defaultUpgradeConcurrency)
}

// defaultUpgradeInterval is how often RunUpgrades sweeps for planes that
// need an upgrade. Override with DATA_PLANE_UPGRADE_INTERVAL_MIN.
const defaultUpgradeInterval = 5 * time.Minute

// UpgradeInterval returns the sweep interval for RunUpgrades.
func UpgradeInterval() time.Duration {
	return envDurationMinutes("DATA_PLANE_UPGRADE_INTERVAL_MIN", defaultUpgradeInterval)
}

// Retry backoff after a failed upgrade: 1, 2, 4 ... minutes, capped at 1 hour.
const (
	upgradeRetryBase = time.Minute
	upgradeRetryMax  = time.Hour
)

func upgradeBackoff(attempts int) time.Duration {
	d := upgradeRetryBase
	for i := 1; i < attempts && d < upgradeRetryMax; i++ {
		d *= 2
	}
	return min(d, upgradeRetryMax)
}

// RunUpgrades runs UpgradeAll once and then every interval until ctx ends.
// The first pass brings planes to a new release's schema; later passes retry
// planes whose upgrade failed for a transient reason once their backoff has
// passed. A sweep with nothing due costs one control-plane query.
func (m *Manager) RunUpgrades(ctx context.Context, interval time.Duration) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		m.UpgradeAll(ctx)
		timer.Reset(interval)
	}
}

// UpgradeAll brings every active dedicated plane that is due to the current
// schema. RunUpgrades calls it on every replica.
//
//   - Only planes that upgradeDue selects are touched: current planes are
//     skipped without opening a connection to them, failed ones wait out
//     their backoff, and planes stuck partway through a migration are left
//     to an operator.
//   - The rest are shuffled and migrated up to upgradeConcurrency at a time.
//   - Before touching a plane a replica claims it on the control plane; a plane
//     claimed by another replica is skipped, so N replicas split the work
//     instead of queueing on golang-migrate's per-database lock.
//   - One failing plane is logged and does not stop the others.
func (m *Manager) UpgradeAll(ctx context.Context) {
	var stores []types.TenantDataStore
	if err := m.control.WithContext(ctx).Select("tenant_id", "capabilities").
		Where("status = ?", types.DataStoreActive).Find(&stores).Error; err != nil {
		logger.Errorf(ctx, "dataplane: list data planes to upgrade: %v", err)
		return
	}
	now := time.Now().UTC()
	pending := make([]uint64, 0, len(stores))
	for _, s := range stores {
		if upgradeDue(s.Capabilities, now) {
			pending = append(pending, s.TenantID)
		}
	}
	if len(pending) == 0 {
		return
	}
	rand.Shuffle(len(pending), func(i, j int) { pending[i], pending[j] = pending[j], pending[i] })
	logger.Infof(ctx, "dataplane: upgrading %d of %d dedicated data planes to schema %d",
		len(pending), len(stores), dataPlaneSchemaVersion)

	sem := make(chan struct{}, upgradeConcurrency())
	var wg sync.WaitGroup
	for _, tenantID := range pending {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func(tenantID uint64) {
			defer wg.Done()
			defer func() { <-sem }()
			m.upgradeClaimed(ctx, tenantID)
		}(tenantID)
	}
	wg.Wait()
}

// schemaCurrent reports whether recorded capabilities say the plane needs no
// upgrade. A plane restored from an older backup is not detected here; the
// admin "upgrade" action migrates it regardless.
func schemaCurrent(caps types.DataPlaneCapabilities) bool {
	return caps.SchemaVersion >= dataPlaneSchemaVersion && !caps.SchemaDirty && caps.UpgradeError == ""
}

// upgradeDue reports whether the background sweep should upgrade a plane now.
// A dirty plane stopped partway through a migration: golang-migrate refuses
// to run on it until an operator repairs it, so retrying only adds load on the
// user's database and noise in the log. The admin "upgrade" action is not
// gated by this and always tries immediately.
func upgradeDue(caps types.DataPlaneCapabilities, now time.Time) bool {
	if schemaCurrent(caps) || caps.SchemaDirty {
		return false
	}
	return caps.NextUpgradeAt == nil || !now.Before(*caps.NextUpgradeAt)
}

// failedUpgradeCapabilities is what Upgrade records after a failure: the last
// known capabilities plus why it failed and when it is retried. It reads the
// plane's migration state to tell the two kinds of failure apart:
//
//   - dirty: a migration started and failed. Retrying cannot help, so no
//     retry is scheduled and the message says where it stopped.
//   - anything else (unreachable, timeout, failed probe): likely transient,
//     retried with exponential backoff.
func failedUpgradeCapabilities(
	ctx context.Context, store *types.TenantDataStore, now time.Time,
) types.DataPlaneCapabilities {
	caps := store.Capabilities
	caps.UpgradeAttempts++
	caps.NextUpgradeAt = nil
	version, dirty, err := readDataPlaneSchemaState(store.ConnectionConfig)
	if err != nil {
		logger.Warnf(ctx, "dataplane: read schema state of tenant %d after a failed upgrade: %v", store.TenantID, err)
	}
	if err == nil && dirty {
		caps.SchemaVersion = version
		caps.SchemaDirty = true
		caps.RetrieverReady = false
		caps.UpgradeError = fmt.Sprintf(
			"schema upgrade stopped partway through migration %d; repair the database, clear the dirty flag, then run upgrade",
			version)
		return caps
	}
	caps.UpgradeError = "schema upgrade failed; see server logs"
	next := now.Add(upgradeBackoff(caps.UpgradeAttempts))
	caps.NextUpgradeAt = &next
	return caps
}

// readDataPlaneSchemaState is swapped in tests.
var readDataPlaneSchemaState = func(cfg types.ConnectionConfig) (uint, bool, error) {
	migrateURL, err := MigrateURL(cfg)
	if err != nil {
		return 0, false, err
	}
	return dataPlaneSchemaState(migrateURL)
}

// upgradeClaimed upgrades one plane while holding its claim. The store is
// re-read under the claim: another replica may have finished the plane, or an
// admin may have disabled it, while this one waited for a worker slot.
func (m *Manager) upgradeClaimed(ctx context.Context, tenantID uint64) {
	release, claimed, err := claimUpgrade(ctx, m.control, tenantID)
	if err != nil {
		logger.Errorf(ctx, "dataplane: claim upgrade of tenant %d: %v", tenantID, err)
		return
	}
	if !claimed {
		logger.Infof(ctx, "dataplane: tenant %d is being upgraded by another replica", tenantID)
		return
	}
	defer release()
	store, err := m.readStore(ctx, tenantID)
	if err != nil {
		logger.Errorf(ctx, "dataplane: read data plane of tenant %d: %v", tenantID, err)
		return
	}
	if store.Status != types.DataStoreActive || !upgradeDue(store.Capabilities, time.Now().UTC()) {
		return
	}
	if _, err := m.Upgrade(ctx, tenantID); err != nil {
		logger.Errorf(ctx, "dataplane: tenant %d stays on its current schema: %v", tenantID, err)
	}
}

// claimUpgrade is swapped in tests.
var claimUpgrade = claimUpgradeOnControlPlane

const (
	upgradeClaimSQL   = "SELECT pg_try_advisory_lock(hashtextextended($1, 0))"
	upgradeReleaseSQL = "SELECT pg_advisory_unlock(hashtextextended($1, 0))"
)

// claimUpgradeOnControlPlane takes a per-tenant session advisory lock on the
// control-plane database, which every replica shares. It never waits: a held
// lock means another replica is upgrading that plane. The lock lives on one
// pinned connection, so a replica that dies mid-upgrade releases it with its
// connection. SQLite control planes run a single process and always claim.
func claimUpgradeOnControlPlane(
	ctx context.Context, control *gorm.DB, tenantID uint64,
) (release func(), claimed bool, err error) {
	if control.Dialector.Name() != "postgres" {
		return func() {}, true, nil
	}
	sqlDB, err := control.DB()
	if err != nil {
		return nil, false, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return nil, false, err
	}
	key := fmt.Sprintf("weknora.dataplane.upgrade:%d", tenantID)
	if err := conn.QueryRowContext(ctx, upgradeClaimSQL, key).Scan(&claimed); err != nil || !claimed {
		_ = conn.Close()
		return nil, false, err
	}
	return func() {
		if _, err := conn.ExecContext(context.WithoutCancel(ctx), upgradeReleaseSQL, key); err != nil {
			// Never hand a connection that may still hold the lock back to the
			// pool: discard it so the server drops the session and the lock.
			logger.Warnf(ctx, "dataplane: release upgrade claim of tenant %d: %v", tenantID, err)
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = conn.Close()
	}, true, nil
}
