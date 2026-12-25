package container

import (
	"context"
	"os"
	"time"

	"github.com/Tencent/WeKnora/internal/application/repository"
	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
)

const resetPendingStaleWindow = 30 * time.Minute

const restartInterruptedMessage = "Task interrupted due to application restart"

// resetPendingTasks resets the state of any knowledge items or sync logs stuck in processing
// due to an unexpected application restart.
//
// In Lite mode (no REDIS_ADDR) normal queued tasks live in process memory, so
// a "processing" row at startup is orphaned unless it has a durable wiki op
// that can be re-triggered.
//
// Distributed mode is intentionally different: Asynq persists queued/retry
// tasks, and another replica may still be executing the same knowledge. A
// startup hook cannot safely distinguish an orphan from a backlogged task that
// has not opened a span yet. HousekeepingService owns that decision because it
// checks BOTH recent span activity and the real Asynq queue. Consequently this
// hook never resets knowledge/summary rows in distributed mode; it only keeps
// the separate sync-log cleanup below.
func resetPendingTasks(db *gorm.DB) {
	resetPendingTasksWithRouter(db, nil)
}

// resetPendingTasksWithRouter reads documents from the knowledge plane each
// tenant owns. The durable guards (queued Wiki ops, pending post-process
// handoffs) live on the control plane, so they are resolved there and applied
// in memory instead of as subqueries on the document statement.
func resetPendingTasksWithRouter(db *gorm.DB, router interfaces.DataPlaneRouter) {
	distributed := os.Getenv("REDIS_ADDR") != ""
	ctx := context.Background()
	spanRepo := repository.NewKnowledgeSpanRepository(db)

	var staleCutoff time.Time
	if distributed {
		staleCutoff = time.Now().UTC().Add(-resetPendingStaleWindow)
	}

	// Resolve Lite-mode orphaned knowledge rows first. A finalizing row whose
	// ONLY remaining slot is backed by a durable wiki op is excluded and resumed
	// by recoverPendingWikiTasks after handlers are registered. Rows with other
	// outstanding in-memory subtasks still fail: the wiki op cannot recover them.
	var stuckKnowledge []types.Knowledge
	if !distributed {
		for _, plane := range resetDataPlanes(ctx, db, router) {
			var rows []types.Knowledge
			q := stuckKnowledgeParseQuery(plane.DB)
			if plane.Dedicated() {
				q = q.Where("tenant_id = ?", plane.TenantID)
			}
			if err := q.Select("id, tenant_id, parse_status, pending_subtasks_count").
				Find(&rows).Error; err != nil {
				logger.Warnf(ctx, "resetPendingTasks: list stuck knowledge failed: %v", err)
				continue
			}
			stuckKnowledge = append(stuckKnowledge, rows...)
		}
	}

	// 1. Reset knowledge parsing tasks (including finalizing rows whose
	// enrichment subtasks were lost with the process).
	stuckIDs := knowledgeIDs(stuckKnowledge)
	var resetCount int64
	var failedPlanes int
	if len(stuckIDs) > 0 {
		protected, err := protectedStartupKnowledgeIDs(ctx, db, stuckKnowledge)
		if err != nil {
			logger.Warnf(ctx, "resetPendingTasks: durable guard probe failed: %v (skipping reset)", err)
		} else {
			for _, plane := range resetDataPlanes(ctx, db, router) {
				ids := plane.knowledgeIDs(stuckKnowledge, protected)
				if len(ids) == 0 {
					continue
				}
				// Rebuild the query instead of reusing the chain after Find();
				// reusing it makes PostgreSQL emit an invalid UPDATE ... FROM self.
				query := stuckKnowledgeParseQuery(plane.DB).Where("id IN ?", ids)
				if plane.Dedicated() {
					// A dedicated plane holds one tenant's rows; scope the write
					// so a row left behind by a mode change is never touched.
					query = query.Where("tenant_id = ?", plane.TenantID)
				}
				result := query.Updates(map[string]interface{}{
					"parse_status":           types.ParseStatusFailed,
					"error_message":          restartInterruptedMessage,
					"pending_subtasks_count": 0,
				})
				if result.Error != nil {
					// One unusable plane must not stop the others: this plane
					// keeps its rows for the next start, the rest continue.
					logger.Warnf(ctx, "resetPendingTasks: reset on data plane of tenant %d failed: %v",
						plane.TenantID, result.Error)
					failedPlanes++
					continue
				}
				resetCount += result.RowsAffected
			}
		}
	}
	if failedPlanes > 0 {
		logger.Warnf(context.Background(),
			"resetPendingTasks: %d data plane(s) could not be reset; the remaining planes continued",
			failedPlanes)
	}
	if resetCount > 0 {
		logger.Infof(context.Background(),
			"Reset %d stuck knowledge parsing tasks to failed state (distributed=%v)",
			resetCount, distributed)

		// Cancel orphaned trace spans only after the owning knowledge rows are
		// terminal. This prevents the UI from showing duplicate running
		// postprocess.* subspans when a later manual retry opens fresh spans.
		// Re-read the successfully reset ids so a row whose status changed in
		// the small SELECT/UPDATE gap is not accidentally cancelled.
		for _, plane := range resetDataPlanes(ctx, db, router) {
			var resetKnowledge []types.Knowledge
			q := plane.DB.Select("id").
				Where("id IN ? AND parse_status = ? AND error_message = ?",
					stuckIDs, types.ParseStatusFailed, restartInterruptedMessage)
			if plane.Dedicated() {
				q = q.Where("tenant_id = ?", plane.TenantID)
			}
			if err := q.Find(&resetKnowledge).Error; err != nil {
				logger.Warnf(ctx, "resetPendingTasks: list reset knowledge failed: %v", err)
				continue
			}
			for _, k := range resetKnowledge {
				attempt, err := spanRepo.LatestAttempt(ctx, k.ID)
				if err != nil || attempt <= 0 {
					continue
				}
				if n, err := spanRepo.CancelAllOpenSpans(ctx, k.ID, attempt,
					"SERVER_RESTART", restartInterruptedMessage); err != nil {
					logger.Warnf(ctx, "resetPendingTasks: cancel spans for %s failed: %v", k.ID, err)
				} else if n > 0 {
					logger.Infof(ctx, "resetPendingTasks: cancelled %d open span(s) for knowledge %s attempt %d",
						n, k.ID, attempt)
				}
			}
		}
	}

	// 2. Lite summary tasks are process-local too. Distributed summary tasks
	// stay in Asynq and must not be failed merely because this replica started.
	if !distributed {
		for _, plane := range resetDataPlanes(ctx, db, router) {
			q := stuckKnowledgeSummaryQuery(plane.DB)
			if plane.Dedicated() {
				q = q.Where("tenant_id = ?", plane.TenantID)
			}
			resultSummary := q.Updates(map[string]interface{}{
				"summary_status": types.SummaryStatusFailed,
			})
			if resultSummary.Error != nil {
				logger.Warnf(context.Background(), "Failed to reset pending summary tasks: %v", resultSummary.Error)
			} else if resultSummary.RowsAffected > 0 {
				logger.Infof(context.Background(),
					"Reset %d stuck summary generation tasks to failed state (distributed=false)",
					resultSummary.RowsAffected)
			}
		}
	}

	// 3. Reset data source sync tasks
	now := time.Now().UTC()
	resultSync := stuckSyncLogQuery(db, distributed, staleCutoff).Updates(map[string]interface{}{
		"status":        types.SyncLogStatusFailed,
		"error_message": "Sync interrupted due to application restart",
		"finished_at":   &now,
	})
	if resultSync.Error != nil {
		logger.Warnf(context.Background(), "Failed to reset pending data source sync tasks: %v", resultSync.Error)
	} else if resultSync.RowsAffected > 0 {
		logger.Infof(context.Background(),
			"Reset %d stuck data source sync tasks to failed state (distributed=%v)",
			resultSync.RowsAffected, distributed)
	}
}

// resetPlane is one knowledge plane the startup reset must visit.
type resetPlane struct {
	DB       *gorm.DB
	TenantID uint64
}

// Dedicated reports whether the plane holds a single tenant's rows.
func (p resetPlane) Dedicated() bool { return p.TenantID != 0 }

// knowledgeIDs narrows the candidate rows to this plane and drops the ids a
// durable control-plane guard protects.
func (p resetPlane) knowledgeIDs(rows []types.Knowledge, protected map[string]bool) []string {
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if row.ID == "" || protected[row.ID] {
			continue
		}
		if p.Dedicated() && row.TenantID != p.TenantID {
			continue
		}
		ids = append(ids, row.ID)
	}
	return ids
}

func resetDataPlanes(ctx context.Context, db *gorm.DB, router interfaces.DataPlaneRouter) []resetPlane {
	planes, err := repository.DataPlanes(ctx, router, db)
	if err != nil {
		logger.Warnf(ctx, "resetPendingTasks: enumerating data planes failed: %v", err)
		return nil
	}
	out := make([]resetPlane, 0, len(planes))
	for _, plane := range planes {
		if !plane.Usable() {
			logger.Warnf(ctx, "resetPendingTasks: skipping data plane of tenant %d: %v", plane.TenantID, plane.Err)
			continue
		}
		out = append(out, resetPlane{DB: plane.DB, TenantID: plane.TenantID})
	}
	return out
}

// protectedStartupKnowledgeIDs resolves the two durable guards that used to be
// subqueries on the document statement: a finalizing row whose only remaining
// slot is a durable Wiki op, and a processing row whose current attempt still
// owns a post-process handoff.
func protectedStartupKnowledgeIDs(
	ctx context.Context, db *gorm.DB, rows []types.Knowledge,
) (map[string]bool, error) {
	protected := make(map[string]bool, len(rows))
	ids := make([]string, 0, len(rows))
	byTenant := make(map[uint64][]string)
	for _, row := range rows {
		if row.ID == "" {
			continue
		}
		ids = append(ids, row.ID)
		if row.ParseStatus == types.ParseStatusProcessing {
			byTenant[row.TenantID] = append(byTenant[row.TenantID], row.ID)
		}
	}
	if len(ids) == 0 {
		return protected, nil
	}

	var wikiKeys []string
	if err := db.WithContext(ctx).Model(&types.TaskPendingOp{}).
		Where("task_type = ? AND scope = ? AND op = ? AND dedup_key IN ?",
			types.TypeWikiIngest, types.TaskScopeKnowledgeBase, "ingest", ids).
		Distinct().Pluck("dedup_key", &wikiKeys).Error; err != nil {
		return nil, err
	}
	wiki := make(map[string]bool, len(wikiKeys))
	for _, key := range wikiKeys {
		wiki[key] = true
	}
	for _, row := range rows {
		if row.ParseStatus == types.ParseStatusFinalizing && row.PendingSubtasksCount == 1 && wiki[row.ID] {
			protected[row.ID] = true
		}
	}

	for tenantID, tenantIDs := range byTenant {
		pending, err := repository.PendingPostProcessKnowledgeIDs(ctx, db, tenantID, tenantIDs)
		if err != nil {
			return nil, err
		}
		for id := range pending {
			protected[id] = true
		}
	}
	return protected, nil
}

// stuckKnowledgeParseQuery selects the documents a Lite restart may reset. It
// carries only knowledge-plane predicates; the durable guards are applied by
// protectedStartupKnowledgeIDs.
func stuckKnowledgeParseQuery(db *gorm.DB) *gorm.DB {
	return db.Model(&types.Knowledge{}).
		Where("parse_status IN ?", resettableParseStatuses())
}

func stuckKnowledgeSummaryQuery(db *gorm.DB) *gorm.DB {
	return db.Model(&types.Knowledge{}).
		Where("summary_status IN ?", []string{types.SummaryStatusPending, types.SummaryStatusProcessing})
}

func stuckSyncLogQuery(db *gorm.DB, distributed bool, staleCutoff time.Time) *gorm.DB {
	q := db.Model(&types.SyncLog{}).
		Where("status = ?", types.SyncLogStatusRunning)
	if distributed {
		q = q.Where("started_at < ?", staleCutoff)
	}
	return q
}

func resettableParseStatuses() []string {
	return []string{
		types.ParseStatusPending,
		types.ParseStatusProcessing,
		types.ParseStatusFinalizing,
		types.ParseStatusDeleting,
	}
}

func knowledgeIDs(rows []types.Knowledge) []string {
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if row.ID != "" {
			ids = append(ids, row.ID)
		}
	}
	return ids
}
