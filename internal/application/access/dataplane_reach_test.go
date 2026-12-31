package access

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/config"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

type fakeShareLookup struct {
	shared map[[2]uint64]bool
	err    error
	calls  int
}

func (f *fakeShareLookup) HasSharedKBFromTenant(_ context.Context, member, source uint64) (bool, error) {
	f.calls++
	if f.err != nil {
		return false, f.err
	}
	return f.shared[[2]uint64{member, source}], nil
}

func reachCaller(tenantID uint64) context.Context {
	return types.WithCaller(context.Background(), types.Caller{TenantID: tenantID, UserID: "u"})
}

func TestDataPlaneReach(t *testing.T) {
	const caller, target = uint64(1), uint64(2)

	t.Run("denies by default and for tenant 0", func(t *testing.T) {
		p := NewDataPlaneReach(&fakeShareLookup{}, nil)
		ok, err := p.Reachable(reachCaller(caller), target)
		require.NoError(t, err)
		require.False(t, ok)
		ok, err = p.Reachable(reachCaller(caller), 0)
		require.NoError(t, err)
		require.False(t, ok)
	})

	t.Run("own tenant", func(t *testing.T) {
		p := NewDataPlaneReach(nil, nil)
		ok, err := p.Reachable(reachCaller(target), target)
		require.NoError(t, err)
		require.True(t, ok)
	})

	t.Run("system admin", func(t *testing.T) {
		p := NewDataPlaneReach(nil, nil)
		ctx := context.WithValue(reachCaller(caller), types.SystemAdminContextKey, true)
		ok, err := p.Reachable(ctx, target)
		require.NoError(t, err)
		require.True(t, ok)
	})

	t.Run("cross-tenant superuser only when enabled", func(t *testing.T) {
		ctx := context.WithValue(reachCaller(caller), types.UserContextKey,
			&types.User{CanAccessAllTenants: true})
		disabled := NewDataPlaneReach(nil, &config.Config{Tenant: &config.TenantConfig{}})
		ok, err := disabled.Reachable(ctx, target)
		require.NoError(t, err)
		require.False(t, ok)

		enabled := NewDataPlaneReach(nil, &config.Config{
			Tenant: &config.TenantConfig{EnableCrossTenantAccess: true},
		})
		ok, err = enabled.Reachable(ctx, target)
		require.NoError(t, err)
		require.True(t, ok)
	})

	t.Run("resolved KB grant for the same caller", func(t *testing.T) {
		p := NewDataPlaneReach(nil, nil)
		ctx := reachCaller(caller)
		grant := kbGrant{caller: types.CallerFromContext(ctx), kbID: "kb", tenantID: target}
		ok, err := p.Reachable(context.WithValue(ctx, types.KBGrantsContextKey, []kbGrant{grant}), target)
		require.NoError(t, err)
		require.True(t, ok)

		// A grant captured for another caller does not carry over.
		other := kbGrant{caller: types.Caller{TenantID: 9}.Normalize(), kbID: "kb", tenantID: target}
		ok, err = p.Reachable(context.WithValue(ctx, types.KBGrantsContextKey, []kbGrant{other}), target)
		require.NoError(t, err)
		require.False(t, ok)
	})

	t.Run("shared agent scope", func(t *testing.T) {
		p := NewDataPlaneReach(nil, nil)
		agent := &types.CustomAgent{TenantID: target}
		agent.Config.KBSelectionMode = "all"
		ok, err := p.Reachable(WithSharedAgent(reachCaller(caller), agent), target)
		require.NoError(t, err)
		require.True(t, ok)

		empty := &types.CustomAgent{TenantID: target}
		empty.Config.KBSelectionMode = "none"
		ok, err = p.Reachable(WithSharedAgent(reachCaller(caller), empty), target)
		require.NoError(t, err)
		require.False(t, ok)
	})

	t.Run("organization share is cached for the TTL", func(t *testing.T) {
		shares := &fakeShareLookup{shared: map[[2]uint64]bool{{caller, target}: true}}
		p := NewDataPlaneReach(shares, nil)
		now := time.Unix(1_000, 0)
		p.now = func() time.Time { return now }

		for i := 0; i < 3; i++ {
			ok, err := p.Reachable(reachCaller(caller), target)
			require.NoError(t, err)
			require.True(t, ok)
		}
		require.Equal(t, 1, shares.calls)

		// After the TTL a revoked share stops opening the pool.
		shares.shared = nil
		now = now.Add(dataPlaneReachTTL + time.Second)
		ok, err := p.Reachable(reachCaller(caller), target)
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, 2, shares.calls)
	})

	t.Run("lookup error is returned and not cached", func(t *testing.T) {
		boom := errors.New("boom")
		shares := &fakeShareLookup{err: boom}
		p := NewDataPlaneReach(shares, nil)
		_, err := p.Reachable(reachCaller(caller), target)
		require.ErrorIs(t, err, boom)
		_, err = p.Reachable(reachCaller(caller), target)
		require.ErrorIs(t, err, boom)
		require.Equal(t, 2, shares.calls)
	})

	t.Run("anonymous caller never consults shares", func(t *testing.T) {
		shares := &fakeShareLookup{}
		p := NewDataPlaneReach(shares, nil)
		ok, err := p.Reachable(context.Background(), target)
		require.NoError(t, err)
		require.False(t, ok)
		require.Zero(t, shares.calls)
	})
}
