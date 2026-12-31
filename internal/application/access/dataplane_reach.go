package access

import (
	"context"
	"sync"
	"time"

	"github.com/Tencent/WeKnora/internal/config"
	"github.com/Tencent/WeKnora/internal/types"
)

// DataPlaneShareLookup reports organization sharing between two tenants.
type DataPlaneShareLookup interface {
	HasSharedKBFromTenant(ctx context.Context, memberTenantID, sourceTenantID uint64) (bool, error)
}

const (
	dataPlaneReachTTL        = 30 * time.Second
	maxDataPlaneReachEntries = 10_000
)

type dataPlaneReachKey struct{ member, source uint64 }

type dataPlaneReachEntry struct {
	shared    bool
	expiresAt time.Time
}

// DataPlaneReach decides whether an external caller may open another tenant's
// dedicated knowledge plane through a routable ID it supplied.
//
// It is a coarse pre-filter, not authorization: a tenant is reachable when the
// caller could hold access to at least one of its KBs. Per-KB checks still run
// on every row that is read. A false answer must therefore never be broader
// than the per-KB rules, which is why every grant source those rules accept is
// accepted here as well.
type DataPlaneReach struct {
	shares DataPlaneShareLookup
	cfg    *config.Config
	now    func() time.Time

	mu    sync.Mutex
	cache map[dataPlaneReachKey]dataPlaneReachEntry
}

// NewDataPlaneReach builds the policy installed on the data plane router.
func NewDataPlaneReach(shares DataPlaneShareLookup, cfg *config.Config) *DataPlaneReach {
	return &DataPlaneReach{
		shares: shares,
		cfg:    cfg,
		now:    time.Now,
		cache:  make(map[dataPlaneReachKey]dataPlaneReachEntry),
	}
}

// Reachable implements dataplane.AccessPolicy.
func (p *DataPlaneReach) Reachable(ctx context.Context, tenantID uint64) (bool, error) {
	if tenantID == 0 {
		return false, nil
	}
	if systemAdmin, _ := ctx.Value(types.SystemAdminContextKey).(bool); systemAdmin {
		return true, nil
	}
	if IsCrossTenantSuperuser(ctx, p.cfg) {
		return true, nil
	}
	caller := types.CallerFromContext(ctx)
	if caller.TenantID == tenantID || grantsReachTenant(ctx, caller, tenantID) {
		return true, nil
	}
	if caller.TenantID == 0 || p.shares == nil {
		return false, nil
	}
	return p.sharedFrom(ctx, caller.TenantID, tenantID)
}

// grantsReachTenant accepts the exact grants HasKBGrant honours: resolved KB
// grants (including transfer tasks) and an authorized shared agent's scope.
func grantsReachTenant(ctx context.Context, caller types.Caller, tenantID uint64) bool {
	grants, _ := ctx.Value(types.KBGrantsContextKey).([]kbGrant)
	for _, grant := range grants {
		if grant.caller == caller && grant.tenantID == tenantID {
			return true
		}
	}
	agent, ok := ctx.Value(types.SharedAgentGrantContextKey).(agentGrant)
	return ok && agent.caller == caller && agent.scope.ReachesTenant(tenantID)
}

// sharedFrom caches organization sharing briefly. A revoked share keeps the
// pool reachable for at most the TTL; the rows themselves stay protected by
// the per-KB checks, so the delay cannot expose data.
func (p *DataPlaneReach) sharedFrom(ctx context.Context, member, source uint64) (bool, error) {
	key := dataPlaneReachKey{member: member, source: source}
	now := p.now()
	p.mu.Lock()
	entry, ok := p.cache[key]
	p.mu.Unlock()
	if ok && now.Before(entry.expiresAt) {
		return entry.shared, nil
	}
	shared, err := p.shares.HasSharedKBFromTenant(ctx, member, source)
	if err != nil {
		return false, err
	}
	p.mu.Lock()
	if len(p.cache) >= maxDataPlaneReachEntries {
		p.cache = make(map[dataPlaneReachKey]dataPlaneReachEntry)
	}
	p.cache[key] = dataPlaneReachEntry{shared: shared, expiresAt: now.Add(dataPlaneReachTTL)}
	p.mu.Unlock()
	return shared, nil
}
