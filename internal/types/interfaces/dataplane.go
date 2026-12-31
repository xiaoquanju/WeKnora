package interfaces

import (
	"context"
	"errors"

	"github.com/Tencent/WeKnora/internal/types"
	"gorm.io/gorm"
)

// ErrDataPlaneTenantNotReachable is returned by ForRoutedTenant when a
// request-originated caller supplied a routable ID of a dedicated tenant it has
// no access path to. Repositories treat it as "no such row", so the ID's
// existence is not disclosed.
var ErrDataPlaneTenantNotReachable = errors.New("dataplane: tenant is not reachable by the caller")

// ErrDataPlaneNotConfigured means a dedicated tenant has not bound its
// PostgreSQL yet. Such a plane can hold no rows, so platform-wide scans skip it.
var ErrDataPlaneNotConfigured = errors.New("dataplane: dedicated data plane has no connection config")

// ErrDataPlaneDisabled means an operator disabled the dedicated plane. Scans
// skip it; requests for that tenant fail closed.
var ErrDataPlaneDisabled = errors.New("dataplane: dedicated data plane is disabled")

// DataPlaneRouter resolves the database handle that owns a tenant's knowledge
// data. Interface lives here so repositories can depend on the abstraction
// without importing the data plane implementation (which owns migration and
// connection-pool infrastructure).
type DataPlaneRouter interface {
	ForTenant(ctx context.Context, tenantID uint64) (*gorm.DB, error)
	// ForRoutedTenant is ForTenant for a tenant decoded from a routable ID.
	// The ID may come from an external caller, so a request-originated context
	// must be able to reach that tenant before its dedicated pool is opened.
	ForRoutedTenant(ctx context.Context, tenantID uint64) (*gorm.DB, error)
	// ForKnowledgeBase routes by the tenant that owns the knowledge base. A KB
	// never changes owner, so it is the authoritative anchor for tables keyed
	// by knowledge_base_id. An unknown KB resolves to the control plane with
	// tenantID=0, where it can own no rows of a dedicated plane.
	ForKnowledgeBase(ctx context.Context, kbID string) (*gorm.DB, uint64, error)
	ForKnowledgeID(ctx context.Context, knowledgeID string) (*gorm.DB, uint64, error)
	ForChunkID(ctx context.Context, chunkID string) (*gorm.DB, uint64, error)
	ForWikiPageID(ctx context.Context, wikiPageID string) (*gorm.DB, uint64, error)
	ForTagID(ctx context.Context, tagID string) (*gorm.DB, uint64, error)
	Dedicated(ctx context.Context, tenantID uint64) (*gorm.DB, bool, error)
	Mode(ctx context.Context, tenantID uint64) (types.KnowledgeDataPlaneMode, error)
	Invalidate(tenantID uint64)
	Close()
}
