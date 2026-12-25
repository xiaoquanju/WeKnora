package repository

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func openPlaneTestDB(t *testing.T, models ...any) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	if len(models) > 0 {
		require.NoError(t, db.AutoMigrate(models...))
	}
	return db
}

// countKnowledgeUpdates counts UPDATE statements against knowledges on db.
func countKnowledgeUpdates(t *testing.T, db *gorm.DB) *int {
	t.Helper()
	n := 0
	require.NoError(t, db.Callback().Update().After("gorm:update").Register("test:count_knowledge_updates",
		func(tx *gorm.DB) {
			if tx.Statement.Table == "knowledges" && tx.Error == nil {
				n++
			}
		}))
	return &n
}

// A routable ID of a shared tenant must keep the single control-plane
// transaction: when the outbox ack fails, the status CAS rolls back with it.
func TestCommitPostProcessSharedRoutableIDStaysAtomic(t *testing.T) {
	control := openPlaneTestDB(t, &types.Knowledge{}, &types.KnowledgeProcessingSpan{})
	router := dataplane.NewRouter(control, dataplane.Options{
		Catalog: mixedCatalog{},
		OpenPool: func(string) (*gorm.DB, error) {
			t.Fatal("a shared tenant must never open a dedicated pool")
			return nil, nil
		},
	})
	t.Cleanup(router.Close)

	id := dataplaneid.NewKnowledgeID(sharedOwner)
	require.NoError(t, control.Create(&types.Knowledge{
		ID: id, TenantID: sharedOwner, KnowledgeBaseID: "kb-sh", ParseStatus: types.ParseStatusProcessing,
	}).Error)
	require.NoError(t, control.Create(&types.KnowledgeProcessingSpan{
		KnowledgeID: id, Attempt: 1, SpanID: "root", Kind: types.SpanKindRoot, Status: types.SpanStatusRunning,
	}).Error)
	// No task_pending_ops table: the ack inside the transaction fails.

	repo := NewKnowledgeRepositoryWithRouter(control, router)
	promoted, err := repo.SetFinalizing(context.Background(), id, 2, 1)
	require.Error(t, err)
	require.False(t, promoted)

	var got types.Knowledge
	require.NoError(t, control.Select("parse_status").First(&got, "id = ?", id).Error)
	require.Equal(t, types.ParseStatusProcessing, got.ParseStatus, "the CAS must roll back with the failed ack")
}

func setupSeedPlanes(t *testing.T, tenantID uint64) (control, data *gorm.DB, seeder interfaces.TaskPendingOpsFinalizingSeeder) {
	t.Helper()
	control = openPlaneTestDB(t, &types.KnowledgeProcessingSpan{})
	require.NoError(t, control.Exec(taskQueueKnowledgeBaseTestDDL).Error)
	require.NoError(t, control.Exec(`INSERT INTO knowledge_bases (id, tenant_id) VALUES ('kb-1', ?)`, tenantID).Error)
	data = control
	if tenantID == dedicatedOwner {
		data = openPlaneTestDB(t)
	}
	require.NoError(t, data.Exec(taskQueueKnowledgeTestDDL).Error)
	require.NoError(t, data.Exec(
		`INSERT INTO knowledges (id, tenant_id, knowledge_base_id, parse_status) VALUES ('knowledge-1', ?, 'kb-1', ?)`,
		tenantID, types.ParseStatusProcessing).Error)
	dedicated := data
	router := dataplane.NewRouter(control, dataplane.Options{
		Catalog:  mixedCatalog{},
		OpenPool: func(string) (*gorm.DB, error) { return dedicated, nil },
	})
	t.Cleanup(router.Close)
	repo := NewTaskPendingOpsRepositoryWithRouter(control, router)
	var ok bool
	seeder, ok = repo.(interfaces.TaskPendingOpsFinalizingSeeder)
	require.True(t, ok)
	return control, data, seeder
}

// On a shared tenant the failed outbox insert rolls the CAS back in the same
// transaction; a compensating revert would only race another worker's seed.
func TestSeedFinalizingSharedTenantDoesNotCompensate(t *testing.T) {
	_, data, seeder := setupSeedPlanes(t, sharedOwner)
	updates := countKnowledgeUpdates(t, data)
	op := makePendingOp(types.TypeWikiIngest, types.TaskScopeKnowledgeBase, "kb-1", "ingest", "knowledge-1", []byte(`{}`))
	op.TenantID = sharedOwner

	promoted, err := seeder.SeedKnowledgeFinalizingWithPendingOp(context.Background(), "knowledge-1", 3, 0, op)
	require.Error(t, err)
	require.False(t, promoted)
	require.Equal(t, 1, *updates, "only the rolled-back CAS may run, never a revert")

	var got types.Knowledge
	require.NoError(t, data.Select("parse_status").First(&got, "id = ?", "knowledge-1").Error)
	require.Equal(t, types.ParseStatusProcessing, got.ParseStatus)
}

// A dedicated tenant commits the CAS on its own plane, so a failed outbox
// insert must be compensated.
func TestSeedFinalizingDedicatedTenantCompensates(t *testing.T) {
	_, data, seeder := setupSeedPlanes(t, dedicatedOwner)
	updates := countKnowledgeUpdates(t, data)
	op := makePendingOp(types.TypeWikiIngest, types.TaskScopeKnowledgeBase, "kb-1", "ingest", "knowledge-1", []byte(`{}`))
	op.TenantID = dedicatedOwner

	promoted, err := seeder.SeedKnowledgeFinalizingWithPendingOp(context.Background(), "knowledge-1", 3, 0, op)
	require.Error(t, err)
	require.False(t, promoted)
	require.Equal(t, 2, *updates, "the committed CAS must be reverted")

	var got types.Knowledge
	require.NoError(t, data.Select("parse_status", "pending_subtasks_count").First(&got, "id = ?", "knowledge-1").Error)
	require.Equal(t, types.ParseStatusProcessing, got.ParseStatus)
	require.Zero(t, got.PendingSubtasksCount)
}
