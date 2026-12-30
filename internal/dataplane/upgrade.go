package dataplane

import (
	"context"
	"database/sql/driver"
	"fmt"
	"math/rand/v2"
	"sync"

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

// UpgradeAll brings every active dedicated plane to the current schema. It
// runs in the background after startup, on every replica.
//
//   - Planes whose recorded schema is already current are skipped without
//     opening a connection to them, so a restart without new migrations costs
//     one control-plane query.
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
	pending := make([]uint64, 0, len(stores))
	for _, s := range stores {
		if !schemaCurrent(s.Capabilities) {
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
		wg.Add(1)
		sem <- struct{}{}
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
	if store.Status != types.DataStoreActive || schemaCurrent(store.Capabilities) {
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
