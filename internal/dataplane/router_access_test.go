package dataplane

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// tenantCatalog answers per tenant: listed tenants are dedicated, the rest shared.
type tenantCatalog struct {
	dedicated map[uint64]bool
}

func (c *tenantCatalog) Mode(_ context.Context, tenantID uint64) (types.KnowledgeDataPlaneMode, error) {
	if c.dedicated[tenantID] {
		return types.KnowledgeDataPlaneDedicated, nil
	}
	return types.KnowledgeDataPlaneShared, nil
}

func (c *tenantCatalog) Store(_ context.Context, tenantID uint64) (*types.TenantDataStore, error) {
	if !c.dedicated[tenantID] {
		return nil, ErrStoreMissing
	}
	return activeStore(tenantID), nil
}

type policyRecorder struct {
	allow map[uint64]bool
	err   error
	asked []uint64
}

func (p *policyRecorder) check(_ context.Context, tenantID uint64) (bool, error) {
	p.asked = append(p.asked, tenantID)
	if p.err != nil {
		return false, p.err
	}
	return p.allow[tenantID], nil
}

func newGuardedRouter(t *testing.T, policy *policyRecorder, dedicated ...uint64) (*router, *gorm.DB, *int) {
	t.Helper()
	control := testDB(t)
	catalog := &tenantCatalog{dedicated: map[uint64]bool{}}
	for _, id := range dedicated {
		catalog.dedicated[id] = true
	}
	opens := 0
	r := NewRouter(control, Options{
		Catalog: catalog,
		OpenPool: func(string) (*gorm.DB, error) {
			opens++
			return testDB(t), nil
		},
		AccessPolicy: policy.check,
	}).(*router)
	t.Cleanup(r.Close)
	return r, control, &opens
}

// requestCtx mimics an authenticated request from callerTenant.
func requestCtx(callerTenant uint64) context.Context {
	ctx := types.WithCaller(context.Background(), types.Caller{TenantID: callerTenant, UserID: "u"})
	ctx = context.WithValue(ctx, types.TenantIDContextKey, callerTenant)
	return types.WithDataPlaneIDGuard(ctx)
}

func TestForRoutedTenantGuard(t *testing.T) {
	const caller, foreign, sharedForeign = uint64(1), uint64(2), uint64(3)

	t.Run("rejects an unreachable dedicated tenant without opening its pool", func(t *testing.T) {
		policy := &policyRecorder{}
		r, _, opens := newGuardedRouter(t, policy, foreign)

		_, err := r.ForRoutedTenant(requestCtx(caller), foreign)
		require.ErrorIs(t, err, ErrTenantNotReachable)
		require.ErrorIs(t, err, interfaces.ErrDataPlaneTenantNotReachable)
		require.Equal(t, []uint64{foreign}, policy.asked)
		require.Zero(t, *opens)

		// The decoded-ID entry points share the guard.
		_, _, err = r.ForKnowledgeID(requestCtx(caller), dataplaneid.NewKnowledgeID(foreign))
		require.ErrorIs(t, err, ErrTenantNotReachable)
		require.Zero(t, *opens)
	})

	t.Run("allows a dedicated tenant the policy grants", func(t *testing.T) {
		policy := &policyRecorder{allow: map[uint64]bool{foreign: true}}
		r, control, opens := newGuardedRouter(t, policy, foreign)

		db, err := r.ForRoutedTenant(requestCtx(caller), foreign)
		require.NoError(t, err)
		require.NotSame(t, control, db)
		require.Equal(t, 1, *opens)
	})

	t.Run("policy error is surfaced, not treated as a denial", func(t *testing.T) {
		boom := errors.New("boom")
		policy := &policyRecorder{err: boom}
		r, _, opens := newGuardedRouter(t, policy, foreign)

		_, err := r.ForRoutedTenant(requestCtx(caller), foreign)
		require.ErrorIs(t, err, boom)
		require.NotErrorIs(t, err, ErrTenantNotReachable)
		require.Zero(t, *opens)
	})

	t.Run("skips the policy for the caller and execution tenant", func(t *testing.T) {
		policy := &policyRecorder{}
		r, _, _ := newGuardedRouter(t, policy, caller, foreign)

		_, err := r.ForRoutedTenant(requestCtx(caller), caller)
		require.NoError(t, err)

		// A handler that already authorized a cross-tenant resource switches
		// the execution tenant; the guard must not second-guess it.
		ctx := types.WithExecutionTenant(requestCtx(caller), foreign)
		_, err = r.ForRoutedTenant(ctx, foreign)
		require.NoError(t, err)
		require.Empty(t, policy.asked)
	})

	t.Run("skips the policy for a shared tenant", func(t *testing.T) {
		policy := &policyRecorder{}
		r, control, opens := newGuardedRouter(t, policy)

		db, err := r.ForRoutedTenant(requestCtx(caller), sharedForeign)
		require.NoError(t, err)
		require.Same(t, control, db)
		require.Empty(t, policy.asked)
		require.Zero(t, *opens)
	})

	t.Run("background context without the request marker is unrestricted", func(t *testing.T) {
		policy := &policyRecorder{}
		r, _, opens := newGuardedRouter(t, policy, foreign)

		ctx := types.WithCaller(context.Background(), types.Caller{TenantID: caller})
		_, err := r.ForRoutedTenant(ctx, foreign)
		require.NoError(t, err)
		require.Empty(t, policy.asked)
		require.Equal(t, 1, *opens)
	})

	t.Run("nil policy keeps the previous behaviour", func(t *testing.T) {
		r, _, opens := newTestRouter(t, &fakeCatalog{
			mode: types.KnowledgeDataPlaneDedicated, store: activeStore(foreign),
		})
		_, err := r.ForRoutedTenant(requestCtx(caller), foreign)
		require.NoError(t, err)
		require.Equal(t, 1, *opens)
	})
}

func TestForKnowledgeBaseRoutesByOwner(t *testing.T) {
	const caller, owner = uint64(1), uint64(2)
	policy := &policyRecorder{allow: map[uint64]bool{owner: true}}
	r, control, opens := newGuardedRouter(t, policy, owner)
	require.NoError(t, control.AutoMigrate(&types.KnowledgeBase{}))
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-dedicated", Name: "d", TenantID: owner}).Error)
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-shared", Name: "s", TenantID: caller}).Error)

	// The owner decides the plane, not the request's tenant.
	db, tenantID, err := r.ForKnowledgeBase(requestCtx(caller), "kb-dedicated")
	require.NoError(t, err)
	require.Equal(t, owner, tenantID)
	require.NotSame(t, control, db)
	require.Equal(t, 1, *opens)

	// A worker context with no tenant at all still lands on the owner's plane.
	db, tenantID, err = r.ForKnowledgeBase(context.Background(), "kb-dedicated")
	require.NoError(t, err)
	require.Equal(t, owner, tenantID)
	require.NotSame(t, control, db)

	db, tenantID, err = r.ForKnowledgeBase(requestCtx(owner), "kb-shared")
	require.NoError(t, err)
	require.Equal(t, caller, tenantID)
	require.Same(t, control, db)

	// Unknown and empty KB IDs resolve to the control plane and are not cached.
	db, tenantID, err = r.ForKnowledgeBase(context.Background(), "kb-missing")
	require.NoError(t, err)
	require.Zero(t, tenantID)
	require.Same(t, control, db)
	_, _, err = r.ForKnowledgeBase(context.Background(), "")
	require.NoError(t, err)

	r.kbMu.RLock()
	require.Equal(t, map[string]uint64{"kb-dedicated": owner, "kb-shared": caller}, r.kbTenants)
	r.kbMu.RUnlock()

	// Ownership is cached: deleting the row (even hard) does not re-query.
	require.NoError(t, control.Unscoped().Where("id = ?", "kb-dedicated").Delete(&types.KnowledgeBase{}).Error)
	_, tenantID, err = r.ForKnowledgeBase(context.Background(), "kb-dedicated")
	require.NoError(t, err)
	require.Equal(t, owner, tenantID)

	// A KB created after a miss is found on the next lookup.
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-missing", Name: "m", TenantID: owner}).Error)
	_, tenantID, err = r.ForKnowledgeBase(context.Background(), "kb-missing")
	require.NoError(t, err)
	require.Equal(t, owner, tenantID)
}

func TestForKnowledgeBaseSoftDeletedStillResolves(t *testing.T) {
	r, control, _ := newGuardedRouter(t, &policyRecorder{}, 2)
	require.NoError(t, control.AutoMigrate(&types.KnowledgeBase{}))
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-gone", Name: "g", TenantID: 2}).Error)
	require.NoError(t, control.Where("id = ?", "kb-gone").Delete(&types.KnowledgeBase{}).Error)

	_, tenantID, err := r.ForKnowledgeBase(context.Background(), "kb-gone")
	require.NoError(t, err)
	require.Equal(t, uint64(2), tenantID)
}

func TestForKnowledgeBaseAppliesGuard(t *testing.T) {
	const caller, owner = uint64(1), uint64(2)
	policy := &policyRecorder{}
	r, control, opens := newGuardedRouter(t, policy, owner)
	require.NoError(t, control.AutoMigrate(&types.KnowledgeBase{}))
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-foreign", Name: "f", TenantID: owner}).Error)

	_, tenantID, err := r.ForKnowledgeBase(requestCtx(caller), "kb-foreign")
	require.ErrorIs(t, err, ErrTenantNotReachable)
	require.Equal(t, owner, tenantID)
	require.Zero(t, *opens)
}

func TestKnowledgeBaseTenantCacheOverflowResets(t *testing.T) {
	r, control, _ := newGuardedRouter(t, &policyRecorder{})
	require.NoError(t, control.AutoMigrate(&types.KnowledgeBase{}))
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-new", Name: "n", TenantID: 7}).Error)

	r.kbMu.Lock()
	for i := 0; i < maxCachedKnowledgeBases; i++ {
		r.kbTenants[strconv.Itoa(i)] = 1
	}
	r.kbMu.Unlock()

	_, tenantID, err := r.ForKnowledgeBase(context.Background(), "kb-new")
	require.NoError(t, err)
	require.Equal(t, uint64(7), tenantID)
	r.kbMu.RLock()
	require.Equal(t, map[string]uint64{"kb-new": 7}, r.kbTenants)
	r.kbMu.RUnlock()
}
