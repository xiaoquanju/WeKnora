package repository

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

type dataPlaneTestCatalog struct {
	mode  types.KnowledgeDataPlaneMode
	store *types.TenantDataStore
}

func (c *dataPlaneTestCatalog) Mode(context.Context, uint64) (types.KnowledgeDataPlaneMode, error) {
	return c.mode.Normalize(), nil
}

func (c *dataPlaneTestCatalog) Store(context.Context, uint64) (*types.TenantDataStore, error) {
	return c.store, nil
}

func setupDataPlaneTest(t *testing.T) (*gorm.DB, *gorm.DB, dataplane.Router) {
	t.Helper()
	open := func() *gorm.DB {
		db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
		require.NoError(t, err)
		require.NoError(t, db.AutoMigrate(
			&types.Knowledge{}, &types.Chunk{}, &types.ChunkRevision{}, &types.KnowledgeTag{},
			&types.KnowledgeTagRelation{}, &types.KnowledgeBase{},
			&types.WikiPage{}, &types.WikiPageRevision{}, &types.WikiFolder{}, &types.WikiPageIssue{},
		))
		return db
	}
	control := open()
	dedicated := open()
	router := dataplane.NewRouter(control, dataplane.Options{
		Catalog: &dataPlaneTestCatalog{mode: types.KnowledgeDataPlaneDedicated, store: &types.TenantDataStore{
			TenantID: 10000,
			Status:   types.DataStoreActive,
			ConnectionConfig: types.ConnectionConfig{
				Host: "127.0.0.1", Username: "u", Database: "d",
			},
		}},
		OpenPool: func(string) (*gorm.DB, error) { return dedicated, nil },
	})
	t.Cleanup(router.Close)
	return control, dedicated, router
}

func TestKnowledgeIDOnlyLookupsRouteByRoutableID(t *testing.T) {
	control, dedicated, router := setupDataPlaneTest(t)
	ctx := context.Background()
	repo := NewKnowledgeRepositoryWithRouter(control, router)

	legacy := &types.Knowledge{ID: uuid.New().String(), TenantID: 10000}
	routableID := dataplaneid.NewKnowledgeID(10000)
	routable := &types.Knowledge{ID: routableID, TenantID: 10000}
	require.NoError(t, control.Create(legacy).Error)
	require.NoError(t, dedicated.Create(routable).Error)

	got, err := repo.GetKnowledgeByIDOnly(ctx, legacy.ID)
	require.NoError(t, err)
	require.Equal(t, legacy.ID, got.ID)

	got, err = repo.GetKnowledgeByIDOnly(ctx, routableID)
	require.NoError(t, err)
	require.Equal(t, routableID, got.ID)

	batch, err := repo.GetKnowledgeBatchByIDOnly(ctx, []string{legacy.ID, routableID})
	require.NoError(t, err)
	require.Len(t, batch, 2)
	ids := map[string]bool{}
	for _, k := range batch {
		ids[k.ID] = true
	}
	require.True(t, ids[legacy.ID])
	require.True(t, ids[routableID])
}

func TestChunkIDOnlyLookupsFanOutAcrossPlanes(t *testing.T) {
	control, dedicated, router := setupDataPlaneTest(t)
	ctx := context.Background()
	repo := NewChunkRepositoryWithRouter(control, router)

	legacy := &types.Chunk{ID: uuid.New().String(), TenantID: 10000, KnowledgeID: "kb"}
	routableID := dataplaneid.NewChunkID(10000)
	routable := &types.Chunk{ID: routableID, TenantID: 10000, KnowledgeID: "kb"}
	child := &types.Chunk{ID: uuid.New().String(), TenantID: 10000, ParentChunkID: routableID}
	require.NoError(t, control.Create(legacy).Error)
	require.NoError(t, dedicated.Create(routable).Error)
	require.NoError(t, dedicated.Create(child).Error)

	got, err := repo.GetChunkByIDOnly(ctx, routableID)
	require.NoError(t, err)
	require.Equal(t, routableID, got.ID)

	chunks, err := repo.ListChunksByIDOnly(ctx, []string{legacy.ID, routableID})
	require.NoError(t, err)
	require.Len(t, chunks, 2)

	evidence, err := repo.ListChunkEvidenceByIDOnly(ctx, []string{legacy.ID, routableID})
	require.NoError(t, err)
	require.Len(t, evidence, 2)

	children, err := repo.ListChunksByParentIDsOnly(ctx, []string{routableID})
	require.NoError(t, err)
	require.Len(t, children, 1)
	require.Equal(t, child.ID, children[0].ID)
}

func TestIDOnlyRepositoriesWithoutRouterKeepOriginalBehavior(t *testing.T) {
	control, _, _ := setupDataPlaneTest(t)
	ctx := context.Background()
	k := &types.Knowledge{ID: uuid.New().String(), TenantID: 10000}
	require.NoError(t, control.Create(k).Error)

	got, err := NewKnowledgeRepository(control).GetKnowledgeByIDOnly(ctx, k.ID)
	require.NoError(t, err)
	require.Equal(t, k.ID, got.ID)

	_, err = NewChunkRepository(nil).ListChunkEvidenceByIDOnly(ctx, nil)
	require.NoError(t, err)
}

func TestDedicatedPlaneWritesRoutableKnowledgeAndChunks(t *testing.T) {
	control, dedicated, router := setupDataPlaneTest(t)
	ctx := context.Background()
	knowledgeRepo := NewKnowledgeRepositoryWithRouter(control, router)
	chunkRepo := NewChunkRepositoryWithRouter(control, router)

	// IDs are tenant-routable from the creation point, so the repository must
	// persist them verbatim and route by the tenant they encode.
	knowledgeID := dataplaneid.NewKnowledgeID(10000)
	knowledge := &types.Knowledge{ID: knowledgeID, TenantID: 10000, KnowledgeBaseID: "kb-1"}
	require.NoError(t, knowledgeRepo.CreateKnowledge(ctx, knowledge))
	require.Equal(t, knowledgeID, knowledge.ID, "repository must not rewrite a routable ID")
	tenantID, _ := mustRoutable(t, knowledge.ID, dataplaneid.Knowledge)
	require.Equal(t, uint64(10000), tenantID)

	var onControl int64
	require.NoError(t, control.Model(&types.Knowledge{}).Where("id = ?", knowledge.ID).Count(&onControl).Error)
	require.Zero(t, onControl, "dedicated knowledge must not land on the control plane")

	parentID := dataplaneid.NewChunkID(10000)
	childID := dataplaneid.NewChunkID(10000)
	chunks := []*types.Chunk{
		{ID: parentID, TenantID: 10000, KnowledgeID: knowledgeID, KnowledgeBaseID: "kb-1"},
		{ID: childID, TenantID: 10000, KnowledgeID: knowledgeID, KnowledgeBaseID: "kb-1", ParentChunkID: parentID},
	}
	require.NoError(t, chunkRepo.CreateChunks(ctx, chunks))

	require.Equal(t, parentID, chunks[0].ID)
	require.Equal(t, childID, chunks[1].ID)
	require.Equal(t, knowledgeID, chunks[0].KnowledgeID)
	require.Equal(t, chunks[0].ID, chunks[1].ParentChunkID)
	require.Equal(t, "kb-1", chunks[0].KnowledgeBaseID, "control-plane KB ID must stay unchanged")

	require.NoError(t, dedicated.Model(&types.Chunk{}).
		Where("id IN ?", []string{chunks[0].ID, chunks[1].ID}).
		Count(&onControl).Error)
	require.Equal(t, int64(2), onControl)

	got, err := knowledgeRepo.GetKnowledgeByIDOnly(ctx, knowledge.ID)
	require.NoError(t, err)
	require.Equal(t, knowledge.ID, got.ID)
	chunk, err := chunkRepo.GetChunkByIDOnly(ctx, chunks[1].ID)
	require.NoError(t, err)
	require.Equal(t, chunks[0].ID, chunk.ParentChunkID)
}

// TestDedicatedTenantScopedCRUDRoutesToDataPlane guards the methods that take
// an explicit tenantID: they must select the dedicated handle.
func TestDedicatedTenantScopedCRUDRoutesToDataPlane(t *testing.T) {
	control, dedicated, router := setupDataPlaneTest(t)
	ctx := context.Background()
	kr := NewKnowledgeRepositoryWithRouter(control, router)
	cr := NewChunkRepositoryWithRouter(control, router)

	kid := dataplaneid.NewKnowledgeID(10000)
	k := &types.Knowledge{ID: kid, TenantID: 10000, KnowledgeBaseID: "kb-1"}
	require.NoError(t, kr.CreateKnowledge(ctx, k))

	got, err := kr.GetKnowledgeByID(ctx, 10000, kid)
	require.NoError(t, err)
	require.Equal(t, k.ID, got.ID)

	got.Title = "updated"
	require.NoError(t, kr.UpdateKnowledge(ctx, got))
	var title string
	require.NoError(t, dedicated.Model(&types.Knowledge{}).Where("id = ?", k.ID).Pluck("title", &title).Error)
	require.Equal(t, "updated", title)

	list, err := kr.ListKnowledgeByKnowledgeBaseID(ctx, 10000, "kb-1")
	require.NoError(t, err)
	require.Len(t, list, 1)

	cid := dataplaneid.NewChunkID(10000)
	require.NoError(t, cr.CreateChunks(ctx, []*types.Chunk{
		{ID: cid, TenantID: 10000, KnowledgeID: kid, KnowledgeBaseID: "kb-1"},
	}))
	chunks, err := cr.ListChunksByID(ctx, 10000, []string{cid})
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	chunk, err := cr.GetChunkByID(ctx, 10000, cid)
	require.NoError(t, err)
	chunk.Content = "edited"
	require.NoError(t, cr.UpdateChunk(ctx, chunk))
	var content string
	require.NoError(t, dedicated.Model(&types.Chunk{}).Where("id = ?", chunk.ID).Pluck("content", &content).Error)
	require.Equal(t, "edited", content)

	// Deletes must follow the same plane, not the control database.
	require.NoError(t, cr.DeleteChunk(ctx, 10000, cid))
	var remaining int64
	require.NoError(t, dedicated.Model(&types.Chunk{}).Count(&remaining).Error)
	require.Zero(t, remaining)
	require.NoError(t, kr.DeleteKnowledge(ctx, 10000, kid))
	require.NoError(t, dedicated.Model(&types.Knowledge{}).Count(&remaining).Error)
	require.Zero(t, remaining)

	var onControl int64
	require.NoError(t, control.Model(&types.Knowledge{}).Count(&onControl).Error)
	require.Zero(t, onControl)
}

func TestSharedPlaneKeepsRoutableIDsOnControlPlane(t *testing.T) {
	control, _, _ := setupDataPlaneTest(t)
	ctx := context.Background()
	router := dataplane.NewRouter(control, dataplane.Options{
		Catalog:  &dataPlaneTestCatalog{mode: types.KnowledgeDataPlaneShared},
		OpenPool: func(string) (*gorm.DB, error) { return control, nil },
	})
	t.Cleanup(router.Close)

	// A shared tenant uses the same routable ID format; only the target
	// database differs.
	knowledgeID := dataplaneid.NewKnowledgeID(10000)
	knowledge := &types.Knowledge{ID: knowledgeID, TenantID: 10000, KnowledgeBaseID: "kb-1"}
	require.NoError(t, NewKnowledgeRepositoryWithRouter(control, router).CreateKnowledge(ctx, knowledge))
	require.Equal(t, knowledgeID, knowledge.ID)

	var onControl int64
	require.NoError(t, control.Model(&types.Knowledge{}).Where("id = ?", knowledgeID).Count(&onControl).Error)
	require.Equal(t, int64(1), onControl)

	chunkID := dataplaneid.NewChunkID(10000)
	chunks := []*types.Chunk{{ID: chunkID, TenantID: 10000, KnowledgeID: knowledgeID, KnowledgeBaseID: "kb-1"}}
	require.NoError(t, NewChunkRepositoryWithRouter(control, router).CreateChunks(ctx, chunks))
	require.Equal(t, chunkID, chunks[0].ID)
}

func mustRoutable(t *testing.T, id string, kind dataplaneid.Kind) (uint64, bool) {
	t.Helper()
	tenantID, ok := dataplaneid.TenantIDForKind(id, kind)
	require.True(t, ok, "expected a routable %s id, got %q", kind, id)
	return tenantID, ok
}

// dedicatedRootFixture seeds one dedicated-tenant document and pins each
// in-memory SQLite plane to a single connection, so the test can interleave a
// control-plane write with a data-plane edit deterministically.
func dedicatedRootFixture(t *testing.T) (*gorm.DB, *gorm.DB, dataplane.Router, *types.Knowledge) {
	t.Helper()
	control, dedicated, router := setupDataPlaneTest(t)
	for _, db := range []*gorm.DB{control, dedicated} {
		sqlDB, err := db.DB()
		require.NoError(t, err)
		sqlDB.SetMaxOpenConns(1)
	}
	require.NoError(t, control.AutoMigrate(&types.KnowledgeProcessingSpan{}))
	require.NoError(t, control.Exec(
		"CREATE UNIQUE INDEX IF NOT EXISTS span_key ON knowledge_processing_spans (knowledge_id,attempt,span_id)",
	).Error)

	const tenantID uint64 = 10000
	expected := &types.Knowledge{
		ID: dataplaneid.NewKnowledgeID(tenantID), TenantID: tenantID,
		KnowledgeBaseID: uuid.NewString(), Source: "upload", FilePath: "before.pdf",
		ParseStatus: types.ParseStatusProcessing,
	}
	require.NoError(t, dedicated.Create(expected).Error)
	return control, dedicated, router, expected
}

// A dedicated tenant validates the scheduled source and allocates the attempt
// root in two databases, so a manual edit can land between the two commits. The
// re-validation after allocation has to undo the root it already committed —
// otherwise a stale producer keeps an open attempt.
func TestCreateRootCancelsDedicatedRootWhenSourceMovesAfterAllocation(t *testing.T) {
	control, dedicated, router, expected := dedicatedRootFixture(t)
	ctx := context.Background()
	repo := NewKnowledgeSpanRepositoryWithRouter(control, router)

	edited := false
	require.NoError(t, control.Callback().Create().After("gorm:create").Register(
		"test:move_source_after_validation",
		func(tx *gorm.DB) {
			if edited || tx.Statement.Table != "knowledge_processing_spans" {
				return
			}
			edited = true
			require.NoError(t, dedicated.Model(&types.Knowledge{}).
				Where("id = ?", expected.ID).
				UpdateColumn("file_path", "after.pdf").Error)
		},
	))

	root := &types.KnowledgeProcessingSpan{
		KnowledgeID: expected.ID, SpanID: uuid.NewString(), Name: "knowledge_processing",
		Kind: types.SpanKindRoot, Status: types.SpanStatusRunning,
	}
	err := repo.CreateRoot(ctx, root, expected)
	require.ErrorContains(t, err, "knowledge source changed before enqueue")
	require.True(t, edited, "the edit must land after the validation transaction committed")

	var stored types.KnowledgeProcessingSpan
	require.NoError(t, control.
		Where("knowledge_id = ? AND span_id = ?", expected.ID, root.SpanID).
		Take(&stored).Error)
	require.Equal(t, types.SpanStatusCancelled, stored.Status)
	require.Equal(t, "SOURCE_CHANGED", stored.ErrorCode)
	require.NotNil(t, stored.FinishedAt)
}

// The extra re-validation must not disturb the normal path: an unchanged source
// keeps the freshly allocated root running.
func TestCreateRootKeepsDedicatedRootWhenSourceStillMatches(t *testing.T) {
	control, _, router, expected := dedicatedRootFixture(t)
	ctx := context.Background()
	repo := NewKnowledgeSpanRepositoryWithRouter(control, router)

	root := &types.KnowledgeProcessingSpan{
		KnowledgeID: expected.ID, SpanID: uuid.NewString(), Name: "knowledge_processing",
		Kind: types.SpanKindRoot, Status: types.SpanStatusRunning,
	}
	require.NoError(t, repo.CreateRoot(ctx, root, expected))
	require.Equal(t, 1, root.Attempt)

	var stored types.KnowledgeProcessingSpan
	require.NoError(t, control.
		Where("knowledge_id = ? AND span_id = ?", expected.ID, root.SpanID).
		Take(&stored).Error)
	require.Equal(t, types.SpanStatusRunning, stored.Status)
	require.Empty(t, stored.ErrorCode)
}
