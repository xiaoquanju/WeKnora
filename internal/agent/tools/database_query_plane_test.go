package tools

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type queryPlaneRouter struct {
	interfaces.DataPlaneRouter
	modes  map[uint64]types.KnowledgeDataPlaneMode
	planes map[uint64]*gorm.DB
}

func (r queryPlaneRouter) Mode(_ context.Context, tenantID uint64) (types.KnowledgeDataPlaneMode, error) {
	if mode, ok := r.modes[tenantID]; ok {
		return mode, nil
	}
	return types.KnowledgeDataPlaneShared, nil
}

func (r queryPlaneRouter) ForTenant(_ context.Context, tenantID uint64) (*gorm.DB, error) {
	return r.planes[tenantID], nil
}

// Joining knowledge_bases with knowledges keeps working on the shared plane;
// only a workspace whose knowledge rows live in another database refuses it.
func TestDatabaseQueryResolvePlaneJoins(t *testing.T) {
	control, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	dedicated, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	router := queryPlaneRouter{
		modes:  map[uint64]types.KnowledgeDataPlaneMode{20: types.KnowledgeDataPlaneDedicated},
		planes: map[uint64]*gorm.DB{20: dedicated},
	}
	join := "SELECT kb.name, COUNT(k.id) FROM knowledge_bases kb LEFT JOIN knowledges k " +
		"ON kb.id = k.knowledge_base_id GROUP BY kb.name"
	targets := func(tenantID uint64) types.SearchTargets {
		return types.SearchTargets{{
			Type: types.SearchTargetTypeKnowledgeBase, KnowledgeBaseID: "kb", TenantID: tenantID,
		}}
	}

	shared := NewDatabaseQueryToolWithRouter(control, targets(10), router)
	db, err := shared.resolvePlane(context.Background(), join, 10)
	require.NoError(t, err)
	require.Same(t, control, db)

	isolated := NewDatabaseQueryToolWithRouter(control, targets(20), router)
	_, err = isolated.resolvePlane(context.Background(), join, 20)
	require.ErrorIs(t, err, errCrossPlaneQuery)
	db, err = isolated.resolvePlane(context.Background(), "SELECT COUNT(*) FROM knowledges", 20)
	require.NoError(t, err)
	require.Same(t, dedicated, db)
	db, err = isolated.resolvePlane(context.Background(), "SELECT name FROM knowledge_bases", 20)
	require.NoError(t, err)
	require.Same(t, control, db)
}
