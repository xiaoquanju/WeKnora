package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// planeSkipRouter hands out a fixed handle per dedicated tenant. Only
// ForTenant is exercised by DataPlanes; every other method panics through the
// nil embedded interface, which keeps the test honest about what it covers.
type planeSkipRouter struct {
	interfaces.DataPlaneRouter
	planes map[uint64]*gorm.DB
}

func (r planeSkipRouter) ForTenant(_ context.Context, tenantID uint64) (*gorm.DB, error) {
	db, ok := r.planes[tenantID]
	if !ok {
		return nil, fmt.Errorf("no plane for tenant %d", tenantID)
	}
	return db, nil
}

func openPlaneSkipDB(t *testing.T, withKnowledge bool) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	if withKnowledge {
		require.NoError(t, db.Exec(knowledgeTestDDL).Error)
	}
	return db
}

// TestHousekeeping_BrokenPlaneIsSkipped pins that one dedicated database
// failing its query only costs that tenant this round: the control plane and
// the healthy dedicated plane after it are still swept.
func TestHousekeeping_BrokenPlaneIsSkipped(t *testing.T) {
	ctx := context.Background()
	control := openPlaneSkipDB(t, true)
	require.NoError(t, control.Exec(housekeepingSpansDDL).Error)
	require.NoError(t, control.Exec(housekeepingPendingOpsDDL).Error)
	require.NoError(t, control.Exec(`CREATE TABLE tenants (
		id INTEGER PRIMARY KEY,
		knowledge_data_plane_mode TEXT NOT NULL DEFAULT 'shared',
		deleted_at DATETIME)`).Error)
	// 10000 sorts before 20000, so an abort on the broken plane would also
	// starve the healthy one.
	require.NoError(t, control.Exec(`INSERT INTO tenants (id, knowledge_data_plane_mode) VALUES
		(1, 'shared'), (10000, ?), (20000, ?)`,
		types.KnowledgeDataPlaneDedicated, types.KnowledgeDataPlaneDedicated).Error)

	broken := openPlaneSkipDB(t, false) // no knowledges table: every query fails
	healthy := openPlaneSkipDB(t, true)

	stale := time.Now().UTC().Add(-3 * time.Hour)
	insert := func(db *gorm.DB, id string, tenantID uint64, parse, summary string) {
		require.NoError(t, db.Exec(
			`INSERT INTO knowledges (id, tenant_id, parse_status, summary_status, updated_at)
			 VALUES (?, ?, ?, ?, ?)`, id, tenantID, parse, summary, stale).Error)
	}
	insert(control, "k-shared", 1, types.ParseStatusPending, types.SummaryStatusProcessing)
	insert(healthy, "k-dedicated", 20000, types.ParseStatusPending, types.SummaryStatusProcessing)
	insert(healthy, "k-done", 20000, types.ParseStatusFailed, "none")

	h := NewHousekeepingServiceWithRouter(control, planeSkipRouter{planes: map[uint64]*gorm.DB{
		10000: broken,
		20000: healthy,
	}}, nil, nil, nil)
	cutoff := time.Now().UTC().Add(-time.Hour)

	var ids []string
	for _, k := range h.sweepCandidates(ctx, cutoff) {
		ids = append(ids, k.ID)
	}
	assert.ElementsMatch(t, []string{"k-shared", "k-dedicated"}, ids)

	assert.EqualValues(t, 2, h.sweepStuckSummaries(ctx, cutoff))
	var summary string
	require.NoError(t, healthy.Raw(`SELECT summary_status FROM knowledges WHERE id = ?`, "k-dedicated").
		Scan(&summary).Error)
	assert.Equal(t, types.SummaryStatusFailed, summary)

	states := h.terminalKnowledgeStates(ctx, []string{"k-done", "k-shared"})
	require.Contains(t, states, "k-done")
	assert.NotContains(t, states, "k-shared")
}
