package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/Tencent/WeKnora/internal/database/dialect"
	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
)

// WikiRecoveryRepository reads document results and atomically restores failed
// Wiki operations without modifying source chunks, indexes, or Wiki pages.
type WikiRecoveryRepository interface {
	ListDocuments(context.Context, uint64, string, string, int, int) (*types.WikiDocumentList, error)
	RetryDocuments(context.Context, uint64, string, []string) (int, error)
}

// ErrWikiRecoveryNotReady reports missing or unfinished source artifacts.
var ErrWikiRecoveryNotReady = errors.New("source document is not ready for Wiki recovery")

// wikiRecoveryRepository reads documents from the knowledge plane and the
// durable Wiki outcome from the control plane. The two sets of rows can no
// longer be joined, so each side is loaded separately and combined here.
type wikiRecoveryRepository struct {
	db     *gorm.DB
	router interfaces.DataPlaneRouter
}

// NewWikiRecoveryRepository constructs the durable Wiki recovery repository.
func NewWikiRecoveryRepository(db *gorm.DB) WikiRecoveryRepository {
	return &wikiRecoveryRepository{db: db}
}

// NewWikiRecoveryRepositoryWithRouter constructs a data-plane-aware repository.
func NewWikiRecoveryRepositoryWithRouter(
	db *gorm.DB, router interfaces.DataPlaneRouter,
) WikiRecoveryRepository {
	return &wikiRecoveryRepository{db: db, router: router}
}

// The archive also contains KB-level asynq failures and retracts. Only a
// current document's ingest operation can be restored through this API.
func wikiRecoveryJSON(db *gorm.DB, field string) string {
	if dialect.IsPostgres(db) {
		return "(payload->>'" + field + "')"
	}
	return "json_extract(payload, '$." + field + "')"
}

// previousWikiFailure is the fixed explanation shown for a document whose
// failure is only visible in the dead-letter archive.
const previousWikiFailure = "Previous Wiki build failed. Check the model settings and server logs"

// wikiRecoveryState is the control-plane projection one document's Wiki outcome
// is derived from. Every field used to be a JOIN arm of a single query.
type wikiRecoveryState struct {
	latestAttempt int
	result        *types.WikiIngestResult
	deadLetter    *types.TaskDeadLetter
	span          *wikiRecoverySpanRow
	pending       bool
	pageRetries   int
	pagesDone     int
	pagesTotal    int
}

// wikiRecoverySpanRow is the subset of a span row the recovery view needs.
type wikiRecoverySpanRow struct {
	ID     int64
	Status string
}

// loadWikiRecoveryStates resolves the control-plane Wiki outcome of every
// requested document. It replaces the former cross-plane JOIN: spans, queue
// rows, ingest results and dead letters all live on the control plane, while
// the documents they describe do not.
func loadWikiRecoveryStates(
	control *gorm.DB, tenantID uint64, kbID string, ids []string,
) (map[string]*wikiRecoveryState, error) {
	states := make(map[string]*wikiRecoveryState, len(ids))
	if len(ids) == 0 {
		return states, nil
	}
	for _, id := range ids {
		states[id] = &wikiRecoveryState{}
	}

	var attemptRows []struct {
		KnowledgeID string `gorm:"column:knowledge_id"`
		Attempt     int    `gorm:"column:attempt"`
	}
	if err := control.Model(&types.KnowledgeProcessingSpan{}).
		Select("knowledge_id, MAX(attempt) AS attempt").
		Where("knowledge_id IN ?", ids).
		Group("knowledge_id").
		Scan(&attemptRows).Error; err != nil {
		return nil, err
	}
	for _, row := range attemptRows {
		if state, ok := states[row.KnowledgeID]; ok {
			state.latestAttempt = row.Attempt
		}
	}

	// A result only counts for the current parse generation, exactly as the
	// former `w.source_attempt >= MAX(attempt)` join arm required.
	var results []types.WikiIngestResult
	if err := control.
		Where("tenant_id = ? AND knowledge_base_id = ? AND knowledge_id IN ?", tenantID, kbID, ids).
		Find(&results).Error; err != nil {
		return nil, err
	}
	for i := range results {
		result := results[i]
		state, ok := states[result.KnowledgeID]
		if !ok || result.SourceAttempt < state.latestAttempt {
			continue
		}
		state.result = &result
	}

	var letters []types.TaskDeadLetter
	if err := control.
		Where("tenant_id = ? AND scope_id = ? AND scope = ? AND task_type = ? AND related_id IN ?"+
			" AND "+wikiRecoveryJSON(control, "op")+" = 'ingest'",
			tenantID, kbID, types.TaskScopeKnowledgeBase, types.TypeWikiIngest, ids).
		Order("id DESC").
		Find(&letters).Error; err != nil {
		return nil, err
	}
	for i := range letters {
		letter := letters[i]
		state, ok := states[letter.RelatedID]
		if !ok || state.deadLetter != nil {
			continue
		}
		// With a result row the archive entry must be the one it points at;
		// without one only entries of the current generation qualify.
		if state.result != nil {
			if state.result.DeadLetterID == nil || *state.result.DeadLetterID != letter.ID {
				continue
			}
		} else if wikiDeadLetterAttempt(letter.Payload) < state.latestAttempt {
			continue
		}
		state.deadLetter = &letter
	}

	var spans []struct {
		ID          int64  `gorm:"column:id"`
		KnowledgeID string `gorm:"column:knowledge_id"`
		Attempt     int    `gorm:"column:attempt"`
		Status      string `gorm:"column:status"`
	}
	if err := control.Model(&types.KnowledgeProcessingSpan{}).
		Select("id, knowledge_id, attempt, status").
		Where("knowledge_id IN ? AND name = ?", ids, "postprocess.wiki").
		Order("id DESC").
		Scan(&spans).Error; err != nil {
		return nil, err
	}
	for _, span := range spans {
		state, ok := states[span.KnowledgeID]
		if !ok || state.span != nil || span.Attempt != state.latestAttempt {
			continue
		}
		state.span = &wikiRecoverySpanRow{ID: span.ID, Status: span.Status}
	}

	var pendingIDs []string
	if err := control.Model(&types.TaskPendingOp{}).
		Where("tenant_id = ? AND scope_id = ? AND scope = ? AND task_type = ?"+
			" AND dedup_key IN ? AND op = 'ingest'",
			tenantID, kbID, types.TaskScopeKnowledgeBase, types.TypeWikiIngest, ids).
		Pluck("dedup_key", &pendingIDs).Error; err != nil {
		return nil, err
	}
	for _, id := range pendingIDs {
		if state, ok := states[id]; ok {
			state.pending = true
		}
	}

	opIDs := make([]int64, 0, len(results))
	for _, result := range results {
		if state, ok := states[result.KnowledgeID]; ok && state.result != nil {
			opIDs = append(opIDs, result.PendingOpID)
		}
	}
	if len(opIDs) > 0 {
		var progress []struct {
			PendingOpID int64 `gorm:"column:pending_op_id"`
			Retries     int   `gorm:"column:retries"`
			Done        int   `gorm:"column:done"`
			Total       int   `gorm:"column:total"`
		}
		if err := control.Model(&types.WikiIngestPageProgress{}).
			Select(`pending_op_id,
				COALESCE(SUM(CASE WHEN attempts > 1 THEN attempts - 1 ELSE 0 END), 0) AS retries,
				COALESCE(SUM(CASE WHEN effects_done THEN 1 ELSE 0 END), 0) AS done,
				COUNT(*) AS total`).
			Where("pending_op_id IN ?", opIDs).
			Group("pending_op_id").
			Scan(&progress).Error; err != nil {
			return nil, err
		}
		byOp := make(map[int64]struct{ retries, done, total int }, len(progress))
		for _, row := range progress {
			byOp[row.PendingOpID] = struct{ retries, done, total int }{row.Retries, row.Done, row.Total}
		}
		for _, result := range results {
			state, ok := states[result.KnowledgeID]
			if !ok || state.result == nil {
				continue
			}
			aggregate := byOp[result.PendingOpID]
			state.pageRetries = aggregate.retries
			state.pagesDone = aggregate.done
			state.pagesTotal = aggregate.total
		}
	}
	return states, nil
}

// queuedWikiOps reports which documents already have ANY durable Wiki op queued
// for their dedup key. The restore path refuses those: a queued retract must not
// be raced by a restored ingest.
func queuedWikiOps(control *gorm.DB, tenantID uint64, kbID string, ids []string) (map[string]bool, error) {
	queued := make(map[string]bool, len(ids))
	if len(ids) == 0 {
		return queued, nil
	}
	var keys []string
	if err := control.Model(&types.TaskPendingOp{}).
		Where("tenant_id = ? AND task_type = ? AND scope = ? AND scope_id = ? AND dedup_key IN ?",
			tenantID, types.TypeWikiIngest, types.TaskScopeKnowledgeBase, kbID, ids).
		Pluck("dedup_key", &keys).Error; err != nil {
		return nil, err
	}
	for _, key := range keys {
		queued[key] = true
	}
	return queued, nil
}

// wikiDeadLetterAttempt mirrors the former
// `COALESCE(CAST(json_extract(payload,'$.attempt') AS INTEGER), 0)` predicate.
func wikiDeadLetterAttempt(payload []byte) int {
	var decoded struct {
		Attempt int `json:"attempt"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return 0
	}
	return decoded.Attempt
}

// wikiStatusOf reproduces the former CASE expression over the joined arms.
func (s *wikiRecoveryState) wikiStatusOf() string {
	status, attempts := "", 0
	if s.result != nil {
		status, attempts = s.result.Status, s.result.Attempts
	}
	spanStatus := ""
	if s.span != nil {
		spanStatus = s.span.Status
	}
	if s.pending {
		// `w.status IS NULL` means no ingest-result row for this generation.
		noResult := s.result == nil
		if status == "running" ||
			((noResult || (status == "pending" && attempts == 0)) && spanStatus == "running") {
			return "running"
		}
		return "pending"
	}
	if s.result != nil {
		switch status {
		case "completed", "partial", "failed", "skipped":
			return status
		}
	}
	if s.deadLetter != nil {
		return "failed"
	}
	switch spanStatus {
	case "done":
		return "completed"
	case "running":
		return "running"
	case "skipped":
		return "skipped"
	}
	return "not_started"
}

// failed reports the former `d.id IS NOT NULL AND NOT pending` predicate.
func (s *wikiRecoveryState) failed() bool {
	return s.deadLetter != nil && !s.pending
}

// document projects the former SELECT list for one document.
func (s *wikiRecoveryState) document(knowledgeID, title, parseStatus string) *types.WikiDocument {
	doc := &types.WikiDocument{
		KnowledgeID: knowledgeID,
		Title:       title,
		ParseStatus: parseStatus,
		WikiStatus:  s.wikiStatusOf(),
		LastError:   "",
	}
	if s.result != nil {
		doc.LastError = s.result.LastError
		doc.ModelCalls = s.result.ModelCalls
		doc.ReportedCalls = s.result.ReportedCalls
		doc.Tokens = s.result.Tokens
		updatedAt := s.result.UpdatedAt
		doc.WikiUpdatedAt = &updatedAt
		doc.FailCount = s.result.Attempts
		if s.result.Status == "running" || s.result.Status == "pending" {
			doc.PageRetries = s.pageRetries
			doc.PagesDone = s.pagesDone
			doc.PagesTotal = s.pagesTotal
			return doc
		}
		doc.PageRetries = s.result.PageRetries
		doc.PagesDone = s.result.PagesDone
		doc.PagesTotal = s.result.PagesTotal
		return doc
	}
	if s.deadLetter != nil {
		doc.LastError = previousWikiFailure
		doc.FailCount = s.deadLetter.FailCount
	}
	return doc
}

// wikiRecoveryDocumentRow is the knowledge-plane projection of one document.
type wikiRecoveryDocumentRow struct {
	ID          string    `gorm:"column:id"`
	Title       string    `gorm:"column:title"`
	ParseStatus string    `gorm:"column:parse_status"`
	CreatedAt   time.Time `gorm:"column:created_at"`
}

func (r *wikiRecoveryRepository) ListDocuments(
	ctx context.Context, tenantID uint64, kbID, status string, page, pageSize int,
) (*types.WikiDocumentList, error) {
	result := &types.WikiDocumentList{Documents: []*types.WikiDocument{}}
	data, err := dbForTenant(ctx, r.router, r.db, tenantID)
	if err != nil {
		return nil, err
	}
	var rows []wikiRecoveryDocumentRow
	if err := data.WithContext(ctx).Model(&types.Knowledge{}).
		Select("id, title, parse_status, created_at").
		Where("tenant_id = ? AND knowledge_base_id = ?", tenantID, kbID).
		Order("created_at DESC, id ASC").
		Scan(&rows).Error; err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	states, err := loadWikiRecoveryStates(r.db.WithContext(ctx), tenantID, kbID, ids)
	if err != nil {
		return nil, err
	}
	// The status filter and both totals depend on control-plane rows, so
	// pagination happens after the two sides are combined.
	matched := make([]*types.WikiDocument, 0, len(rows))
	for _, row := range rows {
		state := states[row.ID]
		if state == nil {
			state = &wikiRecoveryState{}
		}
		if state.failed() {
			result.FailedTotal++
		}
		doc := state.document(row.ID, row.Title, row.ParseStatus)
		if status != "" && doc.WikiStatus != status {
			continue
		}
		matched = append(matched, doc)
	}
	result.Total = int64(len(matched))
	offset := (page - 1) * pageSize
	if offset < 0 {
		offset = 0
	}
	if offset >= len(matched) {
		return result, nil
	}
	end := offset + pageSize
	if end > len(matched) {
		end = len(matched)
	}
	result.Documents = matched[offset:end]
	return result, nil
}

// wikiRetryPlan is one document's restore decision, resolved on the control
// plane before any row is written.
type wikiRetryPlan struct {
	id         string
	deadLetter *types.TaskDeadLetter
	attempt    int
}

// previousParseStatus remembers the status a document had before its
// finalizing counter was seeded, so a failed handoff can be undone. attempt is
// the archived operation's attempt: neither the seed nor its compensation may
// touch a row a newer attempt has stamped since.
type previousParseStatus struct {
	id      string
	status  string
	attempt int
}

func (r *wikiRecoveryRepository) RetryDocuments(
	ctx context.Context, tenantID uint64, kbID string, knowledgeIDs []string,
) (int, error) {
	// Consistent lock order also covers overlapping batch requests on Postgres.
	ids := append([]string(nil), knowledgeIDs...)
	sort.Strings(ids)
	unique := make([]string, 0, len(ids))
	for i, id := range ids {
		if i > 0 && id == ids[i-1] {
			continue
		}
		unique = append(unique, id)
	}

	var plans []wikiRetryPlan
	var seeded []previousParseStatus
	var lost []string
	// fenced collects the documents whose row a newer attempt owns: they are
	// neither seeded nor enqueued, exactly as if the restore had never been
	// requested for them.
	fenced := make(map[string]bool)
	dataCommitted := false
	requeued := 0

	err := runPlaneSteps(ctx, r.router, r.db, tenantID,
		controlStep(func(control *gorm.DB) error {
			// A write acquires the KB lock on both SQLite and Postgres and
			// serializes retries with deletion and other retry requests before
			// reading state.
			locked := control.Model(&types.KnowledgeBase{}).
				Where("tenant_id = ? AND id = ?", tenantID, kbID).
				UpdateColumn("updated_at", gorm.Expr("updated_at"))
			if locked.Error != nil {
				return locked.Error
			}
			if locked.RowsAffected == 0 {
				return errors.New("wiki knowledge base is unavailable")
			}
			active, err := tenantActiveWithinTx(control, tenantID)
			if err != nil {
				return err
			}
			if !active {
				return errors.New("wiki workspace is unavailable")
			}
			states, err := loadWikiRecoveryStates(control, tenantID, kbID, unique)
			if err != nil {
				return err
			}
			// The restore path refuses a document that already has ANY queued
			// op for its dedup key, not just an ingest one — a queued retract
			// must not be raced by a restored ingest.
			queued, err := queuedWikiOps(control, tenantID, kbID, unique)
			if err != nil {
				return err
			}
			for _, id := range unique {
				state := states[id]
				if state == nil || queued[id] || state.deadLetter == nil {
					continue
				}
				var op struct {
					Op          string `json:"op"`
					KnowledgeID string `json:"knowledge_id"`
					Attempt     int    `json:"attempt"`
				}
				if err := json.Unmarshal(state.deadLetter.Payload, &op); err != nil {
					return err
				}
				if op.Op != "ingest" || op.KnowledgeID != id {
					return errors.New("invalid archived Wiki operation")
				}
				plans = append(plans, wikiRetryPlan{id: id, deadLetter: state.deadLetter, attempt: op.Attempt})
			}
			return nil
		}),
		dataStep(func(data *gorm.DB) error {
			// Lock the source row before checking its parse state and current
			// attempt. Every requested document is validated, including the ones
			// the control plane already decided to skip.
			for _, id := range unique {
				locked := data.Model(&types.Knowledge{}).
					Where("tenant_id = ? AND knowledge_base_id = ? AND id = ?", tenantID, kbID, id).
					UpdateColumn("updated_at", gorm.Expr("updated_at"))
				if locked.Error != nil {
					return locked.Error
				}
				if locked.RowsAffected == 0 {
					return ErrKnowledgeNotFound
				}
				var kn types.Knowledge
				if err := data.Where("tenant_id = ? AND id = ?", tenantID, id).Take(&kn).Error; err != nil {
					return err
				}
				if kn.ParseStatus != types.ParseStatusCompleted &&
					kn.ParseStatus != types.ParseStatusFinalizing {
					return fmt.Errorf("%w: source ingestion must finish before retrying Wiki",
						ErrWikiRecoveryNotReady)
				}
			}
			for _, plan := range plans {
				// The archived attempt must still own the row: a reparse that
				// started after the dead letter was written owns the counter
				// this seed would increment.
				if err := fenceParseAttempt(data, plan.id, plan.attempt); err != nil {
					if errors.Is(err, errSkipParseOwner) {
						fenced[plan.id] = true
						continue
					}
					return err
				}
				if err := assertWikiSourceReady(data, tenantID, kbID, plan.id); err != nil {
					return err
				}
				var before string
				if err := data.Model(&types.Knowledge{}).Select("parse_status").
					Where("id = ? AND tenant_id = ?", plan.id, tenantID).
					Scan(&before).Error; err != nil {
					return err
				}
				seed := data.Model(&types.Knowledge{}).
					Where("id = ? AND tenant_id = ? AND knowledge_base_id = ?", plan.id, tenantID, kbID)
				if plan.attempt > 0 {
					seed = seed.Where("parse_attempt <= ?", plan.attempt)
				}
				res := seed.Updates(map[string]interface{}{
					"parse_status":           types.ParseStatusFinalizing,
					"pending_subtasks_count": gorm.Expr("pending_subtasks_count + 1"),
				})
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected == 0 {
					// The row no longer matches the attempt this restore was
					// planned for; leave it to its current owner instead of
					// failing the whole batch.
					fenced[plan.id] = true
					continue
				}
				seeded = append(seeded, previousParseStatus{
					id: plan.id, status: before, attempt: plan.attempt,
				})
			}
			dataCommitted = true
			return nil
		}),
		controlStep(func(control *gorm.DB) error {
			// A dedicated tenant committed the knowledge-plane seed in an
			// earlier transaction, so the queue state is re-read here: an
			// overlapping request may have restored the same document in
			// between. Those plans lose and their seed is undone below.
			queued, err := queuedWikiOps(control, tenantID, kbID, unique)
			if err != nil {
				return err
			}
			for _, plan := range plans {
				if fenced[plan.id] {
					// No seed was written, so there is nothing to hand off.
					continue
				}
				if queued[plan.id] {
					lost = append(lost, plan.id)
					continue
				}
				// The stored payload retains its language and attempt. Existing
				// pages are reconciled by the ordinary ingest worker; source
				// chunks are reused.
				row := &types.TaskPendingOp{
					TenantID: tenantID, TaskType: types.TypeWikiIngest, Scope: types.TaskScopeKnowledgeBase,
					ScopeID: kbID, Op: "ingest", DedupKey: plan.id, Payload: plan.deadLetter.Payload,
				}
				if err := control.Create(row).Error; err != nil {
					return err
				}
				if err := resumeWikiCheckpoint(control, row, plan.deadLetter.ID, plan.attempt); err != nil {
					return err
				}
				// Consume all historical failures of this document up to this
				// snapshot, atomically with enqueue. Repeated requests cannot
				// restore them twice.
				if err := control.Where("tenant_id = ? AND task_type = ? AND scope = ? AND scope_id = ? "+
					"AND related_id = ? AND id <= ? AND "+wikiRecoveryJSON(control, "op")+" = 'ingest'",
					tenantID, types.TypeWikiIngest, types.TaskScopeKnowledgeBase, kbID, plan.id,
					plan.deadLetter.ID,
				).Delete(&types.TaskDeadLetter{}).Error; err != nil {
					return err
				}
				requeued++
			}
			return nil
		}),
	)
	if err != nil {
		// A dedicated tenant commits the knowledge-plane seed before the queue
		// rows exist, so a failed handoff has to be undone by hand. A shared
		// tenant ran every step in one transaction and already rolled back.
		if dataCommitted {
			r.revertWikiRetrySeed(ctx, tenantID, kbID, seeded)
		}
		return 0, err
	}
	if dataCommitted && len(lost) > 0 {
		r.revertWikiRetrySeed(ctx, tenantID, kbID, seededFor(seeded, lost))
	}
	return requeued, nil
}

// seededFor narrows a seed list to the documents whose queue row was never
// written.
func seededFor(seeded []previousParseStatus, ids []string) []previousParseStatus {
	lost := make(map[string]bool, len(ids))
	for _, id := range ids {
		lost[id] = true
	}
	filtered := make([]previousParseStatus, 0, len(ids))
	for _, seed := range seeded {
		if lost[seed.id] {
			filtered = append(filtered, seed)
		}
	}
	return filtered
}

// assertWikiSourceReady keeps the source-chunk guards that used to run inside
// the restore transaction.
func assertWikiSourceReady(data *gorm.DB, tenantID uint64, kbID, id string) error {
	var chunks int64
	if err := data.Model(&types.Chunk{}).Where(
		"tenant_id = ? AND knowledge_base_id = ? AND knowledge_id = ? AND chunk_type IN ? AND content <> ''",
		tenantID, kbID, id, []types.ChunkType{types.ChunkTypeText, types.ChunkTypeImageOCR},
	).Count(&chunks).Error; err != nil {
		return err
	}
	if chunks == 0 {
		return fmt.Errorf("%w: source text chunks are missing; rebuild the document first",
			ErrWikiRecoveryNotReady)
	}
	var unfinished int64
	if err := data.Model(&types.Chunk{}).Where(
		"tenant_id = ? AND knowledge_id = ? AND index_status <> 'ready'", tenantID, id,
	).Count(&unfinished).Error; err != nil {
		return err
	}
	if unfinished > 0 {
		return fmt.Errorf("%w: source chunk indexes must finish before retrying Wiki",
			ErrWikiRecoveryNotReady)
	}
	return nil
}

// revertWikiRetrySeed undoes committed finalizing seeds whose queue rows were
// never written. The guard keeps it from touching a row another worker has
// since re-seeded or already settled.
//
// A shared tenant ran every step inside one transaction, so a rollback already
// undid the seed and this must not run: the row may legitimately sit in
// finalizing with a non-zero counter for an unrelated reason.
func (r *wikiRecoveryRepository) revertWikiRetrySeed(
	ctx context.Context, tenantID uint64, kbID string, seeded []previousParseStatus,
) {
	if len(seeded) == 0 {
		return
	}
	ctx, cancel := compensationContext(ctx)
	defer cancel()
	dedicated, err := dedicatedPlane(ctx, r.router, tenantID)
	if err != nil {
		logger.Errorf(ctx, "Failed to resolve the plane to revert Wiki retry seeds of tenant %d: %v", tenantID, err)
		return
	}
	if !dedicated {
		return
	}
	data, err := dbForTenant(ctx, r.router, r.db, tenantID)
	if err != nil {
		logger.Errorf(ctx, "Failed to open the plane to revert Wiki retry seeds of tenant %d: %v", tenantID, err)
		return
	}
	for _, seed := range seeded {
		query := data.WithContext(ctx).Model(&types.Knowledge{}).
			Where("id = ? AND tenant_id = ? AND knowledge_base_id = ?"+
				" AND parse_status = ? AND pending_subtasks_count > 0",
				seed.id, tenantID, kbID, types.ParseStatusFinalizing)
		if seed.attempt > 0 {
			// A newer attempt stamped since the seed owns the row even when it
			// re-seeded the same counter.
			query = query.Where("parse_attempt <= ?", seed.attempt)
		}
		if err := query.Updates(map[string]interface{}{
			"parse_status":           seed.status,
			"pending_subtasks_count": gorm.Expr("pending_subtasks_count - 1"),
			"updated_at":             time.Now().UTC(),
		}).Error; err != nil {
			// Housekeeping Sweep A fails a document stuck in finalizing later.
			logger.Errorf(ctx, "Failed to revert the Wiki retry seed of %s: %v", seed.id, err)
		}
	}
}
