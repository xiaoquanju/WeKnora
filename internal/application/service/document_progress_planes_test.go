package service

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"testing"
	"time"

	apprepo "github.com/Tencent/WeKnora/internal/application/repository"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// seedProgressStatusMatrix writes documents that cover every branch of the
// status filter: parse states, Wiki on/off/auto-generate off, pending ops of
// the current and an old attempt, settled/failed/running Wiki spans, current
// and legacy dead letters before and after the latest attempt started.
func seedProgressStatusMatrix(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, db.FirstOrCreate(&types.Tenant{ID: 1, Name: "test workspace"}).Error)
	wikiKB := types.KnowledgeBase{ID: "kb", TenantID: 1, Name: "Wiki KB"}
	wikiKB.IndexingStrategy.WikiEnabled = true
	require.NoError(t, db.Create(&wikiKB).Error)
	require.NoError(t, db.Create(&types.KnowledgeBase{ID: "kb-off", TenantID: 1, Name: "No Wiki"}).Error)
	autoOff := false
	require.NoError(t, db.Create(&types.KnowledgeBase{
		ID: "kb-manual", TenantID: 1, Name: "Manual Wiki",
		IndexingStrategy: types.IndexingStrategy{WikiEnabled: true},
		WikiConfig:       &types.WikiConfig{AutoGenerate: &autoOff},
	}).Error)

	base := time.Now().Add(-10 * time.Hour)
	n := 0
	doc := func(id, kb, parse string) {
		n++
		require.NoError(t, db.Create(&types.Knowledge{
			ID: id, TenantID: 1, KnowledgeBaseID: kb, Type: "file", Title: id, FileName: id + ".pdf",
			ParseStatus: parse, CreatedAt: base.Add(time.Duration(n) * time.Minute),
		}).Error)
	}
	span := func(id string, attempt int, name, status string, started time.Time) {
		kind := types.SpanKindStage
		if name == "postprocess.wiki" {
			kind = types.SpanKindSubSpan
		}
		finished := started.Add(time.Minute)
		require.NoError(t, db.Create(&types.KnowledgeProcessingSpan{
			KnowledgeID: id, Attempt: attempt, SpanID: fmt.Sprintf("%s-%d-%s-%d", id, attempt, name, started.UnixNano()),
			Name: name, Kind: kind, Status: status, StartedAt: &started, FinishedAt: &finished,
		}).Error)
	}
	pending := func(id, kb string, attempt int) {
		payload, err := json.Marshal(WikiPendingOp{Op: WikiOpIngest, KnowledgeID: id, Attempt: attempt})
		require.NoError(t, err)
		require.NoError(t, db.Create(&types.TaskPendingOp{
			TenantID: 1, TaskType: types.TypeWikiIngest, Scope: types.TaskScopeKnowledgeBase,
			ScopeID: kb, Op: WikiOpIngest, DedupKey: id, Payload: payload, EnqueuedAt: time.Now(),
		}).Error)
	}
	dead := func(id, kb, payload string, failedAt time.Time) {
		require.NoError(t, db.Create(&types.TaskDeadLetter{
			TenantID: 1, TaskType: types.TypeWikiIngest, Scope: types.TaskScopeKnowledgeBase,
			ScopeID: kb, RelatedID: id, Payload: json.RawMessage(payload),
			LastError: "x", FailCount: 3, FailedAt: failedAt,
		}).Error)
	}

	for _, parse := range []string{
		types.ParseStatusPending, types.ParseStatusProcessing, types.ParseStatusFinalizing,
		types.ParseStatusFailed, types.ParseStatusCancelled, types.ParseStatusDeleting,
	} {
		doc("parse-"+parse, "kb", parse)
	}
	doc("wiki-off", "kb-off", types.ParseStatusCompleted)
	doc("wiki-manual", "kb-manual", types.ParseStatusCompleted)
	pending("wiki-manual", "kb-manual", 0)
	doc("no-wiki-span", "kb", types.ParseStatusCompleted)
	doc("wiki-done", "kb", types.ParseStatusCompleted)
	span("wiki-done", 1, "postprocess.wiki", types.SpanStatusDone, base)
	doc("wiki-skipped", "kb", types.ParseStatusCompleted)
	span("wiki-skipped", 1, "postprocess.wiki", types.SpanStatusSkipped, base)
	doc("wiki-running", "kb", types.ParseStatusCompleted)
	span("wiki-running", 1, "postprocess.wiki", types.SpanStatusRunning, base)
	doc("wiki-failed-span", "kb", types.ParseStatusCompleted)
	span("wiki-failed-span", 1, "postprocess.wiki", types.SpanStatusFailed, base)
	doc("wiki-finalizing-failed", "kb", types.ParseStatusFinalizing)
	span("wiki-finalizing-failed", 1, "postprocess.wiki", types.SpanStatusFailed, base)
	doc("pending-current", "kb", types.ParseStatusCompleted)
	span("pending-current", 2, "postprocess.wiki", types.SpanStatusDone, base)
	pending("pending-current", "kb", 2)
	doc("pending-old-attempt", "kb", types.ParseStatusCompleted)
	span("pending-old-attempt", 2, "postprocess.wiki", types.SpanStatusDone, base)
	pending("pending-old-attempt", "kb", 1)
	doc("pending-no-attempt", "kb", types.ParseStatusCompleted)
	span("pending-no-attempt", 2, "postprocess.wiki", types.SpanStatusDone, base)
	pending("pending-no-attempt", "kb", 0)
	doc("dead-after-done", "kb", types.ParseStatusCompleted)
	span("dead-after-done", 1, "postprocess.wiki", types.SpanStatusDone, base)
	dead("dead-after-done", "kb", `{"attempt":1}`, base.Add(time.Hour))
	doc("dead-before-done", "kb", types.ParseStatusCompleted)
	span("dead-before-done", 1, "postprocess.wiki", types.SpanStatusDone, base.Add(time.Hour))
	dead("dead-before-done", "kb", `{"attempt":1}`, base)
	doc("dead-old-attempt", "kb", types.ParseStatusCompleted)
	span("dead-old-attempt", 2, types.StageDocReader, types.SpanStatusDone, base)
	dead("dead-old-attempt", "kb", `{"attempt":1}`, base.Add(time.Hour))
	doc("legacy-dead-superseded", "kb", types.ParseStatusCompleted)
	span("legacy-dead-superseded", 2, types.StageDocReader, types.SpanStatusDone, base.Add(time.Hour))
	dead("legacy-dead-superseded", "kb", `{}`, base)
	doc("legacy-dead-current", "kb", types.ParseStatusCompleted)
	span("legacy-dead-current", 2, types.StageDocReader, types.SpanStatusDone, base)
	dead("legacy-dead-current", "kb", `{}`, base.Add(time.Hour))
	doc("legacy-dead-attempt0", "kb", types.ParseStatusCompleted)
	dead("legacy-dead-attempt0", "kb", `{}`, base)
}

// TestDocumentProgressSQLMatchesGoStatus runs the control-plane SQL filter and
// the Go filter used for dedicated planes on the same rows: for every status
// they must select the same documents.
func TestDocumentProgressSQLMatchesGoStatus(t *testing.T) {
	db := progressTestDB(t)
	seedProgressStatusMatrix(t, db)
	s := NewDocumentProgressService(db, nil)
	ctx := context.Background()
	for _, status := range []string{"all", "unfinished", "failed", "completed"} {
		t.Run(status, func(t *testing.T) {
			f := DocumentProgressFilter{Status: status, Page: 1, PageSize: 25}
			var fromSQL []string
			require.NoError(t, s.controlQuery(ctx, f).Pluck("k.id", &fromSQL).Error)

			docs, unavailable, err := s.planeDocuments(ctx, f, "", []apprepo.DataPlane{{DB: db}})
			require.NoError(t, err)
			require.Empty(t, unavailable)
			states, err := s.loadStates(ctx, docs)
			require.NoError(t, err)
			var fromGo []string
			for _, doc := range docs {
				if state, ok := states[doc.ID]; ok && state.statusMatches(doc, status) {
					fromGo = append(fromGo, doc.ID)
				}
			}
			sort.Strings(fromSQL)
			sort.Strings(fromGo)
			require.NotEmpty(t, fromSQL)
			require.Equal(t, fromSQL, fromGo)
		})
	}
}

// progressPlaneDB opens a dedicated knowledge plane for the list tests.
func progressPlaneDB(t *testing.T, withKnowledge bool) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "plane.db")), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	if withKnowledge {
		require.NoError(t, db.AutoMigrate(&types.Knowledge{}))
	}
	connection, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connection.Close()) })
	return db
}

// The control plane is paged in SQL and merged with dedicated planes in one
// newest-first order; a dedicated plane that fails its query is reported and
// skipped instead of failing the page.
func TestDocumentProgressMergesControlAndDedicatedPlanes(t *testing.T) {
	control := progressTestDB(t)
	require.NoError(t, control.AutoMigrate(&types.TenantDataStore{}))
	healthy := progressPlaneDB(t, true)
	broken := progressPlaneDB(t, false) // no knowledges table: every query fails
	ctx := context.Background()

	require.NoError(t, control.Create(&types.Tenant{ID: 1, Name: "shared"}).Error)
	require.NoError(t, control.Create(&types.Tenant{
		ID: 10000, Name: "dedicated", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	require.NoError(t, control.Create(&types.Tenant{
		ID: 20000, Name: "broken", KnowledgeDataPlaneMode: types.KnowledgeDataPlaneDedicated,
	}).Error)
	for _, store := range []types.TenantDataStore{
		{TenantID: 10000, Status: types.DataStoreActive},
		{TenantID: 20000, Status: types.DataStoreActive},
	} {
		require.NoError(t, control.Create(&store).Error)
	}
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-shared", TenantID: 1, Name: "Shared"}).Error)
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-ded", TenantID: 10000, Name: "Dedicated"}).Error)

	// Interleaved creation times: s5 d4 s3 d2 s1 d0, newest first.
	base := time.Now().Add(-time.Hour)
	for i := 0; i < 6; i++ {
		db, tenant, kb, prefix := control, uint64(1), "kb-shared", "s"
		if i%2 == 0 {
			db, tenant, kb, prefix = healthy, 10000, "kb-ded", "d"
		}
		require.NoError(t, db.Create(&types.Knowledge{
			ID: fmt.Sprintf("%s%d", prefix, i), TenantID: tenant, KnowledgeBaseID: kb, Type: "file",
			Title: "doc", FileName: "doc.pdf", ParseStatus: types.ParseStatusPending,
			CreatedAt: base.Add(time.Duration(i) * time.Minute),
		}).Error)
	}

	router := progressPlaneRouter{planeSkipRouter{planes: map[uint64]*gorm.DB{10000: healthy, 20000: broken}}, control}
	s := NewDocumentProgressServiceWithRouter(control, router, &progressTestQueue{})
	var got []string
	for page := 1; page <= 3; page++ {
		resp, err := s.List(ctx, DocumentProgressFilter{Status: "all", Page: page, PageSize: 2})
		require.NoError(t, err)
		require.EqualValues(t, 6, resp.Total)
		require.Equal(t, []uint64{20000}, resp.UnavailableTenants)
		for _, d := range resp.Documents {
			got = append(got, d.ID)
		}
	}
	require.Equal(t, []string{"s5", "d4", "s3", "d2", "s1", "d0"}, got)

	unfinished, err := s.List(ctx, DocumentProgressFilter{Status: "unfinished", Page: 2, PageSize: 4})
	require.NoError(t, err)
	require.EqualValues(t, 6, unfinished.Total)
	require.Len(t, unfinished.Documents, 2)
	require.Equal(t, "s1", unfinished.Documents[0].ID)
	require.Equal(t, "d0", unfinished.Documents[1].ID)

	// Detail resolves one document to its plane: a shared workspace's is read
	// by the control-plane SQL, a dedicated one's from its own database.
	for _, id := range []string{"s1", "d0"} {
		detail, err := s.Detail(ctx, id)
		require.NoError(t, err)
		require.Equal(t, id, detail.Document.ID)
	}
}

// progressPlaneRouter routes knowledge IDs by their prefix: "d" lives on
// tenant 10000's dedicated plane, everything else on the control plane.
type progressPlaneRouter struct {
	planeSkipRouter
	control *gorm.DB
}

func (r progressPlaneRouter) ForKnowledgeID(ctx context.Context, id string) (*gorm.DB, uint64, error) {
	if id != "" && id[0] == 'd' {
		db, err := r.ForTenant(ctx, 10000)
		return db, 10000, err
	}
	return r.control, 1, nil
}

func (r progressPlaneRouter) Dedicated(ctx context.Context, tenantID uint64) (*gorm.DB, bool, error) {
	if tenantID == 1 {
		return r.control, false, nil
	}
	db, err := r.ForTenant(ctx, tenantID)
	return db, true, err
}
