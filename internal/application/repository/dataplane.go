package repository

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
)

// Knowledge-plane routing helpers.
//
// Data-plane entity IDs are tenant-routable (see internal/dataplaneid), so a
// repository only needs to pick the database that owns a tenant or an ID. There
// is no locator side-index and no ID rewriting at this boundary: IDs are
// routable from the moment they are generated, which keeps every copy of an ID
// (object storage paths, vector index entries, task payloads, control-plane
// span rows) consistent with the row that owns it.

// idGroup is one data-plane shard of an ID-only lookup.
type idGroup struct {
	db  *gorm.DB
	ids []string
	// tenantID is the dedicated tenant that owns db; 0 is the control plane,
	// which serves every shared tenant and every legacy ID.
	tenantID uint64
}

// skipUnavailablePlane decides what a cross-plane read does with an error from
// one plane. A dedicated plane's failure (disabled, unreachable, failing
// queries) is logged and that plane contributes nothing: one workspace's
// database must not fail a read that spans other workspaces. A control-plane
// error is returned to the caller.
func skipUnavailablePlane(ctx context.Context, tenantID uint64, err error) bool {
	if tenantID == 0 {
		return false
	}
	logger.Warnf(ctx, "knowledge plane of tenant %d is unavailable, skipped in this read: %v", tenantID, err)
	return true
}

// dedicatedPlane reports whether tenantID owns a dedicated knowledge plane.
func dedicatedPlane(ctx context.Context, router interfaces.DataPlaneRouter, tenantID uint64) (bool, error) {
	if router == nil || tenantID == 0 {
		return false, nil
	}
	mode, err := router.Mode(ctx, tenantID)
	if err != nil {
		return false, fmt.Errorf("resolve data plane mode for tenant %d: %w", tenantID, err)
	}
	return mode == types.KnowledgeDataPlaneDedicated, nil
}

// dbForTenant returns the handle that owns tenantID's knowledge data.
func dbForTenant(
	ctx context.Context, router interfaces.DataPlaneRouter, control *gorm.DB, tenantID uint64,
) (*gorm.DB, error) {
	dedicated, err := dedicatedPlane(ctx, router, tenantID)
	if err != nil || !dedicated {
		return control, err
	}
	return router.ForTenant(ctx, tenantID)
}

// dbForTenantSession resolves the plane for a tenant-scoped repository call and
// attaches any routing error to the returned session, so a caller fails closed
// instead of silently querying the control-plane database.
func dbForTenantSession(
	ctx context.Context, router interfaces.DataPlaneRouter, control *gorm.DB, tenantID uint64,
) *gorm.DB {
	session := control.WithContext(ctx)
	db, err := dbForTenant(ctx, router, control, tenantID)
	if err != nil {
		_ = session.AddError(err)
		return session
	}
	return db.WithContext(ctx)
}

// groupIDsByDataPlane implements the grouped fan-out required when IDs may live
// on different databases. Legacy UUIDs (tenantID=0) stay on the control-plane
// handle: a dedicated plane only ever holds routable IDs, so a legacy ID can
// only belong to a shared tenant, whoever asks for it. Routable IDs resolve
// through the router; every shared tenant lands in the one control-plane group,
// so N shared tenants still cost one query. With no router configured the
// repository behaves exactly as before.
//
// A tenant decoded from an ID the caller cannot reach (see
// DataPlaneRouter.ForRoutedTenant) is dropped from the result: its IDs behave
// exactly like rows that do not exist, so a crafted ID neither opens that pool
// nor reveals whether the row exists.
//
// A dedicated plane that cannot be opened fails the call; batch reads use
// readIDGroups instead.
func groupIDsByDataPlane(
	ctx context.Context,
	router interfaces.DataPlaneRouter,
	control *gorm.DB,
	ids []string,
	kind dataplaneid.Kind,
) ([]idGroup, error) {
	return groupIDs(ctx, router, control, ids, kind, false)
}

// readIDGroups is groupIDsByDataPlane for batch reads: a dedicated plane that
// cannot be opened is logged and left out, so its IDs read as missing instead
// of failing the rows that live elsewhere.
func readIDGroups(
	ctx context.Context,
	router interfaces.DataPlaneRouter,
	control *gorm.DB,
	ids []string,
	kind dataplaneid.Kind,
) ([]idGroup, error) {
	return groupIDs(ctx, router, control, ids, kind, true)
}

func groupIDs(
	ctx context.Context,
	router interfaces.DataPlaneRouter,
	control *gorm.DB,
	ids []string,
	kind dataplaneid.Kind,
	skipUnavailable bool,
) ([]idGroup, error) {
	if router == nil || len(ids) == 0 {
		return []idGroup{{db: control, ids: ids}}, nil
	}
	byTenant := make(map[uint64][]string)
	for _, id := range ids {
		tenantID, _ := dataplaneid.TenantIDForKind(id, kind)
		byTenant[tenantID] = append(byTenant[tenantID], id)
	}
	tenantIDs := make([]uint64, 0, len(byTenant))
	for tenantID := range byTenant {
		tenantIDs = append(tenantIDs, tenantID)
	}
	sort.Slice(tenantIDs, func(i, j int) bool { return tenantIDs[i] < tenantIDs[j] })

	index := make(map[uint64]int)
	var groups []idGroup
	add := func(key uint64, db *gorm.DB, groupIDs []string) {
		at, ok := index[key]
		if !ok {
			at = len(groups)
			index[key] = at
			groups = append(groups, idGroup{db: db, tenantID: key})
		}
		groups[at].ids = append(groups[at].ids, groupIDs...)
	}
	for _, tenantID := range tenantIDs {
		if tenantID == 0 {
			add(0, control, byTenant[0])
			continue
		}
		db, err := router.ForRoutedTenant(ctx, tenantID)
		if errors.Is(err, interfaces.ErrDataPlaneTenantNotReachable) {
			continue
		}
		dedicated, modeErr := dedicatedPlane(ctx, router, tenantID)
		if modeErr != nil {
			return nil, modeErr
		}
		if err != nil {
			if dedicated && skipUnavailable {
				skipUnavailablePlane(ctx, tenantID, err)
				continue
			}
			return nil, fmt.Errorf("resolve data plane for tenant %d: %w", tenantID, err)
		}
		if !dedicated {
			add(0, control, byTenant[tenantID])
			continue
		}
		add(tenantID, db, byTenant[tenantID])
	}
	return groups, nil
}

// dbForDataPlaneID resolves the plane that owns a single ID.
func dbForDataPlaneID(
	ctx context.Context,
	router interfaces.DataPlaneRouter,
	control *gorm.DB,
	id string,
	kind dataplaneid.Kind,
) (*gorm.DB, error) {
	groups, err := groupIDsByDataPlane(ctx, router, control, []string{id}, kind)
	if err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		// The caller cannot reach the ID's tenant: answer exactly as for a
		// missing row instead of disclosing that the tenant exists.
		session := control.WithContext(ctx)
		_ = session.AddError(gorm.ErrRecordNotFound)
		return session, nil
	}
	return groups[0].db, nil
}

// dbForIDSession resolves the plane from a routable ID for methods that have no
// tenant parameter. A routing error is attached to the session so the following
// statement fails closed.
func dbForIDSession(
	ctx context.Context, router interfaces.DataPlaneRouter, control *gorm.DB,
	id string, kind dataplaneid.Kind,
) *gorm.DB {
	session := control.WithContext(ctx)
	db, err := dbForDataPlaneID(ctx, router, control, id, kind)
	if err != nil {
		_ = session.AddError(err)
		return session
	}
	return db.WithContext(ctx)
}

// dbForKnowledgeBaseSession resolves the handle for methods keyed by
// knowledge_base_id / slug. The KB's owner decides the plane, never the request
// context: a caller reading a KB shared from another tenant, or a worker
// without a tenant in ctx, must still land on the plane that holds the rows. A
// routing failure is attached to the session so the statement fails closed.
func dbForKnowledgeBaseSession(
	ctx context.Context, router interfaces.DataPlaneRouter, control *gorm.DB, kbID string,
) *gorm.DB {
	session := control.WithContext(ctx)
	if router == nil {
		return session
	}
	db, _, err := router.ForKnowledgeBase(ctx, kbID)
	if errors.Is(err, interfaces.ErrDataPlaneTenantNotReachable) {
		// Fail as a missing row; never fall back to the control plane, where
		// a write would land on the wrong plane.
		_ = session.AddError(gorm.ErrRecordNotFound)
		return session
	}
	if err != nil {
		_ = session.AddError(fmt.Errorf("resolve data plane for knowledge base %s: %w", kbID, err))
		return session
	}
	return db.WithContext(ctx)
}

// knowledgeBasePlanes groups kbIDs by the plane that owns them for a read,
// preserving the first-seen order of planes so a single-plane call issues
// exactly one query. A dedicated plane that cannot be opened is logged and its
// KBs are left out (see skipUnavailablePlane).
func knowledgeBasePlanes(
	ctx context.Context, router interfaces.DataPlaneRouter, control *gorm.DB, kbIDs []string,
) ([]idGroup, error) {
	if router == nil {
		return []idGroup{{db: control.WithContext(ctx), ids: kbIDs}}, nil
	}
	index := make(map[uint64]int)
	var groups []idGroup
	for _, kbID := range kbIDs {
		db, tenantID, err := router.ForKnowledgeBase(ctx, kbID)
		if errors.Is(err, interfaces.ErrDataPlaneTenantNotReachable) {
			// Unreachable KBs contribute nothing, like KBs that do not exist.
			continue
		}
		if err != nil && tenantID != 0 {
			// The owner resolved, so the error came from opening its plane;
			// a dedicated one is skipped, anything else is a control-plane error.
			if dedicated, modeErr := dedicatedPlane(ctx, router, tenantID); modeErr == nil && dedicated {
				skipUnavailablePlane(ctx, tenantID, err)
				continue
			}
		}
		if err != nil {
			return nil, fmt.Errorf("resolve data plane for knowledge base %s: %w", kbID, err)
		}
		dedicated, err := dedicatedPlane(ctx, router, tenantID)
		if err != nil {
			return nil, err
		}
		// Every shared tenant lives on the control plane, so they share a group.
		key := uint64(0)
		if dedicated {
			key = tenantID
		}
		at, ok := index[key]
		if !ok {
			at = len(groups)
			index[key] = at
			groups = append(groups, idGroup{db: db.WithContext(ctx), tenantID: key})
		}
		groups[at].ids = append(groups[at].ids, kbID)
	}
	return groups, nil
}

// DataPlane is one knowledge-plane database a platform-wide scan must visit.
//
// The control plane holds every shared tenant's rows, so its TenantID is 0 and
// a scan must not add a tenant predicate. A dedicated plane holds exactly one
// tenant's rows and a scan must scope to it, so a stale row that somehow
// survived a mode change can never be read as another tenant's.
type DataPlane struct {
	// DB owns this plane's knowledge rows.
	DB *gorm.DB
	// TenantID is the dedicated tenant this plane belongs to; 0 identifies the
	// control plane, which holds every shared tenant.
	TenantID uint64
	// Err is set when a bound, active dedicated plane could not be opened
	// (its database is unreachable). A platform-wide sweep skips such a plane
	// instead of aborting: the others still need maintenance, and skipping
	// only defers this one. User-facing reads report it as unavailable.
	Err error
}

// Dedicated reports whether the plane is one tenant's own database.
func (p DataPlane) Dedicated() bool { return p.TenantID != 0 }

// Usable reports whether the plane can be queried.
func (p DataPlane) Usable() bool { return p.Err == nil && p.DB != nil }

// DataPlanes enumerates every knowledge plane a platform-wide scan must visit:
// the control plane plus one handle per active dedicated plane. With no router
// configured the control plane is the only plane, so single-database
// deployments keep their existing behaviour.
//
// Dedicated workspaces whose plane is not bound yet (no store row) or is
// disabled are not listed at all: an unbound plane can hold no rows, and a
// disabled one must not be dialled. Neither may break a scan over everyone
// else's data, and neither costs a connection.
func DataPlanes(
	ctx context.Context, router interfaces.DataPlaneRouter, control *gorm.DB,
) ([]DataPlane, error) {
	if router == nil {
		return []DataPlane{{DB: control}}, nil
	}
	var tenantIDs []uint64
	if err := control.WithContext(ctx).Model(&types.TenantDataStore{}).
		Where("status = ?", types.DataStoreActive).
		Order("tenant_id").
		Pluck("tenant_id", &tenantIDs).Error; err != nil {
		return nil, fmt.Errorf("enumerate dedicated data planes: %w", err)
	}
	planes := make([]DataPlane, 0, len(tenantIDs)+1)
	planes = append(planes, DataPlane{DB: control})
	for _, tenantID := range tenantIDs {
		db, err := router.ForTenant(ctx, tenantID)
		planes = append(planes, DataPlane{DB: db, TenantID: tenantID, Err: err})
	}
	return planes, nil
}

// DataPlaneForTenant returns the handle that owns tenantID's knowledge rows.
// It is the exported form of dbForTenant for services that write a single
// tenant's row outside a repository.
func DataPlaneForTenant(
	ctx context.Context, router interfaces.DataPlaneRouter, control *gorm.DB, tenantID uint64,
) (*gorm.DB, error) {
	return dbForTenant(ctx, router, control, tenantID)
}

// DataPlaneForKnowledgeID returns the handle that owns one knowledge ID.
func DataPlaneForKnowledgeID(
	ctx context.Context, router interfaces.DataPlaneRouter, control *gorm.DB, id string,
) (*gorm.DB, error) {
	return dbForDataPlaneID(ctx, router, control, id, dataplaneid.Knowledge)
}

// Repository-level routing shortcuts. They keep call sites terse while every
// handle still comes from the shared helpers above.

func (r *knowledgeRepository) dbFor(ctx context.Context, tenantID uint64) *gorm.DB {
	return dbForTenantSession(ctx, r.router, r.db, tenantID)
}

func (r *chunkRepository) dbFor(ctx context.Context, tenantID uint64) *gorm.DB {
	return dbForTenantSession(ctx, r.router, r.db, tenantID)
}

func (r *knowledgeRepository) dbForID(ctx context.Context, id string, kind dataplaneid.Kind) *gorm.DB {
	return dbForIDSession(ctx, r.router, r.db, id, kind)
}

// planeStep is one unit of work bound to a plane.
type planeStep struct {
	control bool
	fn      func(*gorm.DB) error
}

func controlStep(fn func(*gorm.DB) error) planeStep { return planeStep{control: true, fn: fn} }

func dataStep(fn func(*gorm.DB) error) planeStep { return planeStep{fn: fn} }

// runPlaneSteps runs the steps in the given order.
//
// A shared tenant keeps every step inside one transaction, so its behaviour and
// atomicity are unchanged. A dedicated tenant cannot join the two databases:
// consecutive steps on the same plane share one transaction, and every plane
// change starts a new transaction. Callers must therefore keep each step safe
// on its own — a data-plane write re-validates with a row-level CAS (a newer
// attempt landing between two steps turns it into a no-op), and a control-plane
// side effect that must not outlive a failed data step runs after it.
func runPlaneSteps(
	ctx context.Context,
	router interfaces.DataPlaneRouter,
	control *gorm.DB,
	tenantID uint64,
	steps ...planeStep,
) error {
	if len(steps) == 0 {
		return nil
	}
	dedicated, err := dedicatedPlane(ctx, router, tenantID)
	if err != nil {
		return err
	}
	if !dedicated {
		return control.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			for _, step := range steps {
				if err := step.fn(tx); err != nil {
					return err
				}
			}
			return nil
		})
	}
	for i := 0; i < len(steps); {
		end := i + 1
		for end < len(steps) && steps[end].control == steps[i].control {
			end++
		}
		db := control
		if !steps[i].control {
			// Resolve the plane for every data group instead of once per
			// operation: an Invalidate during a long cross-plane operation
			// (disable, DSN rotation, retirement) must fail the next data step
			// rather than let it keep writing through a retired handle.
			dataDB, err := router.ForTenant(ctx, tenantID)
			if err != nil {
				return err
			}
			db = dataDB
		}
		group := steps[i:end]
		if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			for _, step := range group {
				if err := step.fn(tx); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		i = end
	}
	return nil
}

// withPlanes runs a control-plane step and a knowledge data-plane step.
//
// The control-plane step (spans, task queue, tenant accounting) commits first
// and the data-plane step then re-validates with a row-level CAS. Every caller
// already asserts RowsAffected on its data-plane writes, so a newer attempt that
// lands between the two steps makes the data-plane step a no-op instead of
// overwriting it.
func (r *knowledgeRepository) withPlanes(
	ctx context.Context,
	tenantID uint64,
	controlFn func(control *gorm.DB) error,
	dataFn func(data *gorm.DB) error,
) error {
	return runPlaneSteps(ctx, r.router, r.db, tenantID, controlStep(controlFn), dataStep(dataFn))
}

// withDataThenControl is for steps whose data-plane CAS decides whether the
// control-plane side effect may happen at all (quota accounting). Committing the
// data step first keeps a losing CAS from double-counting; a crash between the
// two commits can only under-count recoverable accounting, never corrupt rows.
func (r *knowledgeRepository) withDataThenControl(
	ctx context.Context,
	tenantID uint64,
	dataFn func(data *gorm.DB) error,
	controlFn func(control *gorm.DB) error,
) error {
	return runPlaneSteps(ctx, r.router, r.db, tenantID, dataStep(dataFn), controlStep(controlFn))
}

// runRootPlanes allocates a parse root and then runs the caller's steps as one
// logical step. Root allocation validates the scheduled source on the knowledge
// plane, so it cannot be folded into a control step.
func (r *knowledgeRepository) runRootPlanes(
	ctx context.Context,
	root *types.KnowledgeProcessingSpan,
	expected *types.Knowledge,
	steps ...planeStep,
) error {
	spans := knowledgeSpanRepository{db: r.db, router: r.router}
	rootSteps, err := spans.rootSteps(ctx, root, expected)
	if err != nil {
		return err
	}
	all := append(rootSteps, steps...)
	var tenantID uint64
	if expected != nil {
		tenantID = expected.TenantID
	}
	return runPlaneSteps(ctx, r.router, r.db, tenantID, all...)
}

// compensationTimeout bounds one cross-database undo.
const compensationTimeout = 30 * time.Second

// compensationContext detaches an undo from the caller's cancellation: a
// request that was cancelled half-way through a cross-plane write is exactly
// the case whose committed half must still be undone. The timeout keeps an
// unreachable plane from holding the goroutine forever.
func compensationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), compensationTimeout)
}
