package repository

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// parseAttemptPlanes is a dedicated tenant whose knowledge row lives on its own
// plane while the span tree stays on the control plane.
type parseAttemptPlanes struct {
	control, data *gorm.DB
	router        dataplane.Router
	id            string
}

func setupParseAttemptPlanes(t *testing.T, status string) parseAttemptPlanes {
	t.Helper()
	control := openPlaneTestDB(t, &types.KnowledgeProcessingSpan{}, &types.KnowledgeBase{}, &types.TaskPendingOp{})
	require.NoError(t, control.Exec(
		"CREATE UNIQUE INDEX IF NOT EXISTS span_key ON knowledge_processing_spans (knowledge_id,attempt,span_id)",
	).Error)
	data := openPlaneTestDB(t, &types.Knowledge{})
	router := dataplane.NewRouter(control, dataplane.Options{
		Catalog:  mixedCatalog{},
		OpenPool: func(string) (*gorm.DB, error) { return data, nil },
	})
	t.Cleanup(router.Close)
	id := dataplaneid.NewKnowledgeID(dedicatedOwner)
	require.NoError(t, data.Create(&types.Knowledge{
		ID: id, TenantID: dedicatedOwner, KnowledgeBaseID: "kb-ded", ParseStatus: status,
		FilePath: "a.pdf", Source: "a.pdf",
	}).Error)
	return parseAttemptPlanes{control: control, data: data, router: router, id: id}
}

func (p parseAttemptPlanes) addRoot(t *testing.T, attempt int) {
	t.Helper()
	require.NoError(t, p.control.Create(&types.KnowledgeProcessingSpan{
		KnowledgeID: p.id, Attempt: attempt, SpanID: "root", Kind: types.SpanKindRoot,
		Status: types.SpanStatusRunning, Metadata: types.JSONMap{"versioned_handoff": true},
	}).Error)
}

func (p parseAttemptPlanes) stamped(t *testing.T) int {
	t.Helper()
	var v []int
	require.NoError(t, p.data.Model(&types.Knowledge{}).Where("id = ?", p.id).Pluck("parse_attempt", &v).Error)
	require.Len(t, v, 1)
	return v[0]
}

// stampBehindControlFence reproduces the race the control-plane fence cannot
// see on a dedicated plane: a stale delivery passed the span check, then a
// newer root was allocated and stamped before its data-plane write.
func (p parseAttemptPlanes) stampBehindControlFence(t *testing.T, attempt int) {
	t.Helper()
	require.NoError(t, stampParseAttempt(p.data, p.id, attempt))
}

func TestCreateRootStampsParseAttemptOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusPending)
	spans := NewKnowledgeSpanRepositoryWithRouter(p.control, p.router)
	var expected types.Knowledge
	require.NoError(t, p.data.First(&expected, "id = ?", p.id).Error)

	for want := 1; want <= 2; want++ {
		root := &types.KnowledgeProcessingSpan{
			KnowledgeID: p.id, SpanID: "root", Kind: types.SpanKindRoot, Status: types.SpanStatusRunning,
		}
		require.NoError(t, spans.CreateRoot(context.Background(), root, &expected))
		require.Equal(t, want, root.Attempt)
		require.Equal(t, want, p.stamped(t))
	}

	// The stamp only moves forward.
	require.NoError(t, stampParseAttempt(p.data, p.id, 1))
	require.Equal(t, 2, p.stamped(t))

	// Saving a stale struct cannot move it backwards either.
	expected.ParseAttempt = 0
	require.NoError(t, p.data.Save(&expected).Error)
	require.Equal(t, 2, p.stamped(t))
}

func TestFinalizeSubtaskDeclinesSupersededAttemptOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusFinalizing)
	require.NoError(t, p.data.Model(&types.Knowledge{}).Where("id = ?", p.id).
		UpdateColumn("pending_subtasks_count", 2).Error)
	p.addRoot(t, 1)
	p.stampBehindControlFence(t, 2)
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)

	_, promoted, err := repo.FinalizeSubtask(context.Background(), p.id, 1)
	require.NoError(t, err)
	require.False(t, promoted)
	var got types.Knowledge
	require.NoError(t, p.data.First(&got, "id = ?", p.id).Error)
	require.Equal(t, 2, got.PendingSubtasksCount, "a superseded subtask must not drain the newer counter")

	// The current attempt still drains it.
	count, _, err := repo.FinalizeSubtask(context.Background(), p.id, 2)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

func TestSetFinalizingDeclinesSupersededAttemptOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusProcessing)
	p.addRoot(t, 1)
	p.stampBehindControlFence(t, 2)
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)

	promoted, err := repo.SetFinalizing(context.Background(), p.id, 3, 1)
	require.NoError(t, err)
	require.False(t, promoted)
	var got types.Knowledge
	require.NoError(t, p.data.First(&got, "id = ?", p.id).Error)
	require.Equal(t, types.ParseStatusProcessing, got.ParseStatus)
}

func TestFailExhaustedParseDeclinesSupersededAttemptOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusProcessing)
	p.addRoot(t, 1)
	p.stampBehindControlFence(t, 2)
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)
	var k types.Knowledge
	require.NoError(t, p.data.First(&k, "id = ?", p.id).Error)

	failed, err := repo.(*knowledgeRepository).FailExhaustedParse(context.Background(), &k, 1, "boom")
	require.NoError(t, err)
	require.False(t, failed, "a superseded delivery must not fail a healthy newer run")
	var got types.Knowledge
	require.NoError(t, p.data.First(&got, "id = ?", p.id).Error)
	require.Equal(t, types.ParseStatusProcessing, got.ParseStatus)
}

// fenceTrace records, per transaction on db, whether the attempt fence was
// taken before a span root was inserted.
type fenceTrace struct {
	locked   map[string]bool
	inserts  int
	unfenced int
}

func traceAttemptFence(t *testing.T, db *gorm.DB) *fenceTrace {
	t.Helper()
	tr := &fenceTrace{locked: map[string]bool{}}
	txKey := func(tx *gorm.DB) string { return fmt.Sprintf("%p", tx.Statement.ConnPool) }
	require.NoError(t, db.Callback().Raw().After("gorm:raw").Register("test:trace_fence", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "knowledge_processing_spans SET attempt = attempt") {
			tr.locked[txKey(tx)] = true
		}
	}))
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:trace_root", func(tx *gorm.DB) {
		if tx.Statement.Table != "knowledge_processing_spans" {
			return
		}
		tr.inserts++
		if !tr.locked[txKey(tx)] {
			tr.unfenced++
		}
	}))
	return tr
}

// A dedicated tenant runs each plane step in its own transaction. MAX(attempt)+1
// must still be computed under the fence, or two concurrent roots get the same
// attempt number (their span IDs differ, so the unique key does not stop it).
func TestCreateRootAllocatesUnderFenceOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusPending)
	trace := traceAttemptFence(t, p.control)
	spans := NewKnowledgeSpanRepositoryWithRouter(p.control, p.router)
	var expected types.Knowledge
	require.NoError(t, p.data.First(&expected, "id = ?", p.id).Error)

	root := &types.KnowledgeProcessingSpan{
		KnowledgeID: p.id, SpanID: "root-a", Kind: types.SpanKindRoot, Status: types.SpanStatusRunning,
	}
	require.NoError(t, spans.CreateRoot(context.Background(), root, &expected))
	require.Equal(t, 1, trace.inserts)
	require.Zero(t, trace.unfenced, "the root must be allocated in a transaction that holds the attempt fence")
}

func TestAdoptLegacyParseAllocatesUnderFenceOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusProcessing)
	trace := traceAttemptFence(t, p.control)
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)
	var k types.Knowledge
	require.NoError(t, p.data.First(&k, "id = ?", p.id).Error)

	root := &types.KnowledgeProcessingSpan{
		KnowledgeID: p.id, SpanID: "adopted", Kind: types.SpanKindRoot, Status: types.SpanStatusRunning,
	}
	attempt, err := repo.(*knowledgeRepository).AdoptLegacyParse(context.Background(), &k, root)
	require.NoError(t, err)
	require.Equal(t, 1, attempt)
	require.Equal(t, 1, trace.inserts)
	require.Zero(t, trace.unfenced)
}

// The adoption decision is made before the data-plane validation commits. A
// versioned root that lands in that gap must win: the adopter re-checks under
// the fence and backs off instead of allocating a newer attempt over it.
func TestAdoptLegacyParseYieldsToRootCommittedDuringValidation(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusProcessing)
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)
	var k types.Knowledge
	require.NoError(t, p.data.First(&k, "id = ?", p.id).Error)

	injected := false
	require.NoError(t, p.data.Callback().Query().After("gorm:query").Register("test:versioned_root_lands",
		func(tx *gorm.DB) {
			if injected || tx.Statement.Table != "knowledges" {
				return
			}
			injected = true
			p.addRoot(t, 1)
		}))

	root := &types.KnowledgeProcessingSpan{
		KnowledgeID: p.id, SpanID: "adopted", Kind: types.SpanKindRoot, Status: types.SpanStatusRunning,
	}
	attempt, err := repo.(*knowledgeRepository).AdoptLegacyParse(context.Background(), &k, root)
	require.NoError(t, err)
	require.True(t, injected)
	require.Zero(t, attempt, "a legacy delivery must not take over a versioned attempt")

	var roots []types.KnowledgeProcessingSpan
	require.NoError(t, p.control.Where("knowledge_id = ?", p.id).Find(&roots).Error)
	require.Len(t, roots, 1)
	require.Equal(t, "root", roots[0].SpanID)
	require.Zero(t, p.stamped(t), "nothing may be stamped for an allocation that did not happen")
}

// On a dedicated plane the CAS commits before the outbox ack. If the ack then
// fails, the delivery must still report the promotion: a retry would see the
// row past processing, read that as "cancelled" and skip the enrichment
// fan-out. The leftover outbox row is dropped by the replay sweep.
func TestSetFinalizingReportsPromotionWhenDedicatedAckFails(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusProcessing)
	p.addRoot(t, 1)
	require.NoError(t, p.control.Migrator().DropTable(&types.TaskPendingOp{}))
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)

	promoted, err := repo.SetFinalizing(context.Background(), p.id, 2, 1)
	require.NoError(t, err)
	require.True(t, promoted)
	var got types.Knowledge
	require.NoError(t, p.data.First(&got, "id = ?", p.id).Error)
	require.Equal(t, types.ParseStatusFinalizing, got.ParseStatus)
	require.Equal(t, 2, got.PendingSubtasksCount)
}

func TestSetFinalizingAcksOutboxOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusProcessing)
	p.addRoot(t, 1)
	op := makePendingOp(types.TypeKnowledgePostProcess, types.TaskScopeKnowledge, p.id, "publish", "1", []byte(`{}`))
	op.TenantID = dedicatedOwner
	require.NoError(t, p.control.Create(op).Error)
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)

	promoted, err := repo.SetFinalizing(context.Background(), p.id, 2, 1)
	require.NoError(t, err)
	require.True(t, promoted)
	var left int64
	require.NoError(t, p.control.Model(&types.TaskPendingOp{}).Count(&left).Error)
	require.Zero(t, left, "a promoted delivery acknowledges its outbox entry")
}

// A dedicated tenant commits the stamp before resetting the row to pending. A
// newer reparse that stamps and starts running in that gap owns the row: the
// older reparse must back off instead of resetting it.
func TestBeginReparseYieldsToNewerAttemptOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusCompleted)
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)
	var k types.Knowledge
	require.NoError(t, p.data.First(&k, "id = ?", p.id).Error)

	injected := false
	require.NoError(t, p.control.Callback().Update().After("gorm:update").Register("test:newer_reparse_lands",
		func(tx *gorm.DB) {
			if injected || tx.Statement.Table != "knowledge_processing_spans" || p.stamped(t) != 1 {
				return
			}
			injected = true
			p.stampBehindControlFence(t, 2)
			require.NoError(t, p.data.Model(&types.Knowledge{}).Where("id = ?", p.id).Updates(map[string]any{
				"parse_status": types.ParseStatusProcessing, "pending_subtasks_count": 3,
			}).Error)
		}))

	root := &types.KnowledgeProcessingSpan{
		KnowledgeID: p.id, SpanID: "root", Kind: types.SpanKindRoot, Status: types.SpanStatusRunning,
	}
	err := repo.(*knowledgeRepository).BeginReparse(context.Background(), &k, root, nil)
	require.True(t, injected)
	require.ErrorIs(t, err, ErrReparseSuperseded)
	var got types.Knowledge
	require.NoError(t, p.data.First(&got, "id = ?", p.id).Error)
	require.Equal(t, types.ParseStatusProcessing, got.ParseStatus)
	require.Equal(t, 3, got.PendingSubtasksCount)
}

// Draining a disabled lane releases the slot in a later transaction on a
// dedicated plane; a newer attempt stamped in between keeps its counter.
func TestDrainUnclaimedSkipsNewerAttemptOnDedicatedPlane(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusFinalizing)
	require.NoError(t, p.data.Model(&types.Knowledge{}).Where("id = ?", p.id).
		UpdateColumn("pending_subtasks_count", 2).Error)
	p.stampBehindControlFence(t, 1)
	p.addRoot(t, 1)
	op := makePendingOp(types.TypeWikiIngest, types.TaskScopeKnowledgeBase, "kb-ded", "ingest", p.id, []byte(`{}`))
	op.TenantID = dedicatedOwner
	require.NoError(t, p.control.Create(op).Error)

	injected := false
	require.NoError(t, p.control.Callback().Delete().After("gorm:delete").Register("test:newer_attempt_lands",
		func(tx *gorm.DB) {
			if injected || tx.Statement.Table != "task_pending_ops" {
				return
			}
			injected = true
			p.stampBehindControlFence(t, 2)
		}))

	repo := NewTaskPendingOpsRepositoryWithRouter(p.control, p.router)
	drainer, ok := repo.(interfaces.TaskPendingOpsDrainer)
	require.True(t, ok)
	keys, err := drainer.DrainUnclaimedAndRelease(context.Background(),
		types.TypeWikiIngest, types.TaskScopeKnowledgeBase, "kb-ded", "ingest", time.Now())
	require.NoError(t, err)
	require.True(t, injected)
	require.Equal(t, []string{p.id}, keys)
	var got types.Knowledge
	require.NoError(t, p.data.First(&got, "id = ?", p.id).Error)
	require.Equal(t, 2, got.PendingSubtasksCount, "a stale drain must not release the newer attempt's slot")
}

// Rows written before the column existed carry 0 and stay writable by any
// attempt, so an in-flight pre-upgrade parse is not stranded.
func TestLegacyUnstampedRowAcceptsAnyAttempt(t *testing.T) {
	p := setupParseAttemptPlanes(t, types.ParseStatusProcessing)
	p.addRoot(t, 3)
	repo := NewKnowledgeRepositoryWithRouter(p.control, p.router)

	promoted, err := repo.SetFinalizing(context.Background(), p.id, 1, 3)
	require.NoError(t, err)
	require.True(t, promoted)
}
