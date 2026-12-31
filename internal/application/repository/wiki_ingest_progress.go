package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/database/dialect"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	wikiProgressIngestOp            = "ingest"
	wikiSourceAttemptFenceTrigger   = "trg_wiki_source_attempt_fence"
	wikiSourceAttemptFenceNamespace = "weknora:wiki-source-attempt:"
)

var _ interfaces.WikiIngestProgressRepository = (*taskPendingOpsRepository)(nil)

// orderedWikiClaims 固定加锁顺序，并拒绝重复 ID 携带不同领取信息的请求。
func orderedWikiClaims(claims []types.WikiProgressClaim) ([]types.WikiProgressClaim, error) {
	if len(claims) == 0 {
		return nil, types.ErrWikiProgressPlanMissing
	}
	byID := make(map[int64]types.WikiProgressClaim, len(claims))
	for _, claim := range claims {
		if claim.PendingOpID <= 0 || claim.Epoch <= 0 || claim.TenantID == 0 ||
			claim.KnowledgeBaseID == "" || claim.KnowledgeID == "" || claim.Op == "" {
			return nil, types.ErrWikiProgressClaimLost
		}
		if old, ok := byID[claim.PendingOpID]; ok && old != claim {
			return nil, types.ErrWikiProgressClaimLost
		}
		if claim.TenantID != claims[0].TenantID || claim.KnowledgeBaseID != claims[0].KnowledgeBaseID {
			return nil, types.ErrWikiProgressClaimLost
		}
		byID[claim.PendingOpID] = claim
	}
	ordered := make([]types.WikiProgressClaim, 0, len(byID))
	for _, claim := range byID {
		ordered = append(ordered, claim)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].PendingOpID < ordered[j].PendingOpID })
	return ordered, nil
}

// wikiProgressRowLock 在 PostgreSQL 上串行化提交；SQLite 依赖事务写锁及冲突时回滚。
func wikiProgressRowLock(db *gorm.DB, strength string) *gorm.DB {
	if dialect.IsPostgres(db) {
		return db.Clauses(clause.Locking{Strength: strength})
	}
	return db
}

// lockWikiClaim 检查不可变的队列归属和领取代次。失主不能读改旧计划，更不能清理新领取。
func lockWikiClaim(tx *gorm.DB, claim types.WikiProgressClaim) (*types.TaskPendingOp, error) {
	return readWikiClaim(wikiProgressRowLock(tx, "UPDATE"), claim)
}

// readWikiClaim 也用于归属失效后的错误分类；真正写入仍必须经过带锁的同一校验。
func readWikiClaim(tx *gorm.DB, claim types.WikiProgressClaim) (*types.TaskPendingOp, error) {
	var row types.TaskPendingOp
	err := tx.Where("id = ?", claim.PendingOpID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, types.ErrWikiProgressClaimLost
	}
	if err != nil {
		return nil, err
	}
	if row.ClaimEpoch != claim.Epoch || row.ClaimedAt == nil ||
		row.TenantID != claim.TenantID || row.TaskType != types.TypeWikiIngest ||
		row.Scope != types.TaskScopeKnowledgeBase || row.ScopeID != claim.KnowledgeBaseID ||
		row.DedupKey != claim.KnowledgeID || row.Op != claim.Op {
		return nil, types.ErrWikiProgressClaimLost
	}
	var payload struct {
		Attempt int `json:"attempt"`
	}
	if err := json.Unmarshal(row.Payload, &payload); err != nil {
		return nil, fmt.Errorf("decode wiki pending attempt: %w", err)
	}
	if payload.Attempt != claim.Attempt {
		return nil, types.ErrWikiProgressClaimLost
	}
	return &row, nil
}

// wikiControlOwnersActive 在短事务中确认租户与知识库仍有效（控制面）。
// retract 允许源文档已删除，因为它正负责撤回该文档的旧贡献。
func wikiControlOwnersActive(tx *gorm.DB, claims []types.WikiProgressClaim) error {
	claim := claims[0]
	for _, query := range []*gorm.DB{
		tx.Model(&types.Tenant{}).Select("id").Where("id = ?", claim.TenantID),
		tx.Model(&types.KnowledgeBase{}).Select("id").
			Where("id = ? AND tenant_id = ?", claim.KnowledgeBaseID, claim.TenantID),
	} {
		var row struct{ ID string }
		if err := wikiProgressRowLock(query, "SHARE").Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return types.ErrWikiProgressOwnerGone
			}
			return err
		}
	}
	return nil
}

// wikiSourceOwnersActive 确认 ingest 源文档仍有效（知识面）。
// 同批可能包含同文档多个事件，去重后按文档 ID 加锁，避免与另一个批次形成反向锁序。
func wikiSourceOwnersActive(tx *gorm.DB, claims []types.WikiProgressClaim) error {
	claim := claims[0]
	ids := make(map[string]struct{})
	for _, claim := range claims {
		if claim.Op == wikiProgressIngestOp {
			ids[claim.KnowledgeID] = struct{}{}
		}
	}
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	for _, id := range ordered {
		var row struct {
			ID          string
			ParseStatus *string
		}
		query := tx.Model(&types.Knowledge{}).Select("id", "parse_status").
			Where("id = ? AND tenant_id = ? AND knowledge_base_id = ?", id, claim.TenantID, claim.KnowledgeBaseID)
		if err := wikiProgressRowLock(query, "SHARE").Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return types.ErrWikiProgressOwnerGone
			}
			return err
		}
		// 取消/删除先改变状态再清理队列；即使 scrub 失败，迟到结果也不能恢复写入。
		if row.ParseStatus != nil &&
			(*row.ParseStatus == types.ParseStatusCancelled || *row.ParseStatus == types.ParseStatusDeleting) {
			return types.ErrWikiProgressOwnerGone
		}
	}
	return nil
}

// wikiProgressOwnerSteps 按既定锁序返回归属检查的平面步骤：源代次屏障与租户/知识库
// 在控制面，源文档在知识面。共享租户仍然只有一个事务，锁序与原子性完全不变。
//
// ownerGone 记录归属失效，后续控制面步骤据此区分“仍持有正确领取”与“失主”。
func wikiProgressOwnerSteps(
	claims []types.WikiProgressClaim, ownerGone *bool,
) []planeStep {
	return []planeStep{
		controlStep(func(tx *gorm.DB) error {
			if err := lockWikiSourceAttempts(tx, claims); err != nil {
				return err
			}
			if err := wikiControlOwnersActive(tx, claims); err != nil {
				if errors.Is(err, types.ErrWikiProgressOwnerGone) {
					*ownerGone = true
					return nil
				}
				return err
			}
			return nil
		}),
		dataStep(func(tx *gorm.DB) error {
			if *ownerGone {
				return nil
			}
			if err := wikiSourceOwnersActive(tx, claims); err != nil {
				if errors.Is(err, types.ErrWikiProgressOwnerGone) {
					*ownerGone = true
					return nil
				}
				return err
			}
			return nil
		}),
	}
}

// lockWikiClaimsTx 在已通过归属检查后锁定有序队列行（控制面）。
func lockWikiClaimsTx(tx *gorm.DB, ordered []types.WikiProgressClaim) error {
	for _, claim := range ordered {
		if _, err := lockWikiClaim(tx, claim); err != nil {
			return err
		}
	}
	return nil
}

// resolveWikiOwnerGone 只有仍持有正确领取才能报告“归属已失效”；错误归属或旧代次仍是失主。
// 此分支不获取队列锁，保持归属在前的写入锁序。
func resolveWikiOwnerGone(tx *gorm.DB, ordered []types.WikiProgressClaim) error {
	for _, claim := range ordered {
		if _, claimErr := readWikiClaim(tx, claim); claimErr != nil {
			return claimErr
		}
	}
	return types.ErrWikiProgressOwnerGone
}

// lockWikiSourceAttempts pairs with migration 140's shared span-writer fence.
// Acquire it before owner/claim locks: a newer INSERT must either commit before
// the following READ COMMITTED snapshot or wait until this authorized write ends.
func lockWikiSourceAttempts(tx *gorm.DB, claims []types.WikiProgressClaim) error {
	if !dialect.IsPostgres(tx) {
		return nil
	}
	ids := make(map[string]struct{})
	for _, claim := range claims {
		if claim.Op == wikiProgressIngestOp {
			ids[claim.KnowledgeID] = struct{}{}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	// Match INSERT's table-before-advisory order, while preventing concurrent
	// trigger disable/drop. ROW EXCLUSIVE remains compatible with normal writers.
	if err := tx.Exec("LOCK TABLE knowledge_processing_spans IN ROW EXCLUSIVE MODE").Error; err != nil {
		return err
	}
	var available bool
	if err := tx.Raw(`SELECT current_setting('transaction_isolation') = 'read committed'
		AND EXISTS (SELECT 1 FROM pg_trigger
			WHERE tgrelid = 'knowledge_processing_spans'::regclass
			AND tgname = ? AND NOT tgisinternal AND tgenabled = 'A')`,
		wikiSourceAttemptFenceTrigger).Scan(&available).Error; err != nil {
		return err
	}
	// A missing migration, disabled trigger, or fixed old snapshot must fail
	// closed rather than silently publishing without the source-attempt barrier.
	if !available {
		return errors.New("wiki source attempt fence unavailable: require migration 140 and READ COMMITTED")
	}
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	for _, id := range ordered {
		if err := tx.Exec(`SELECT pg_advisory_xact_lock(hashtextextended(
			? || 'knowledge_processing_spans'::regclass::oid::text || ':' || ?, 0))`,
			wikiSourceAttemptFenceNamespace, id).Error; err != nil {
			return err
		}
	}
	return nil
}

// wikiClaimLock carries one authorized claim batch across plane steps.
//
// The former single transaction locked the source-attempt fence, the owners and
// the queue rows in one go. A dedicated tenant cannot join the control plane
// with the knowledge plane, so the fence and control owners, the knowledge
// documents and the queue rows become separate steps in the same order. A
// shared tenant still runs every step inside one transaction, which keeps the
// lock order and the atomicity exactly as before.
type wikiClaimLock struct {
	ordered   []types.WikiProgressClaim
	ownerGone bool
}

// newWikiClaimLock fixes the lock order and rejects duplicate IDs carrying
// different claim information.
func newWikiClaimLock(claims []types.WikiProgressClaim) (*wikiClaimLock, error) {
	ordered, err := orderedWikiClaims(claims)
	if err != nil {
		return nil, err
	}
	return &wikiClaimLock{ordered: ordered}, nil
}

func (l *wikiClaimLock) tenantID() uint64 { return l.ordered[0].TenantID }

// ownerSteps checks the source-attempt fence and every owner before any queue
// row is locked.
func (l *wikiClaimLock) ownerSteps() []planeStep {
	return wikiProgressOwnerSteps(l.ordered, &l.ownerGone)
}

// claimStep locks the ordered queue rows and runs the caller's control work.
//
// The fence is re-acquired here because a dedicated tenant committed the
// previous control step before it reached the knowledge plane: a newer source
// attempt that landed in between must still be rejected before this write.
func (l *wikiClaimLock) claimStep(work func(control *gorm.DB) error) planeStep {
	return controlStep(func(control *gorm.DB) error {
		if l.ownerGone {
			return resolveWikiOwnerGone(control, l.ordered)
		}
		if err := lockWikiSourceAttempts(control, l.ordered); err != nil {
			return err
		}
		if err := lockWikiClaimsTx(control, l.ordered); err != nil {
			return err
		}
		return work(control)
	})
}

// readWikiPageProgressTx requires the plan and the requested page to exist for
// every ordered claim. The caller must already hold the queue row locks, so the
// plan and the receipts come from the same stable state.
func readWikiPageProgressTx(
	tx *gorm.DB, ordered []types.WikiProgressClaim, slug string,
) ([]types.WikiIngestPageProgress, error) {
	pages := make([]types.WikiIngestPageProgress, 0, len(ordered))
	for _, claim := range ordered {
		current, err := wikiSourceAttemptSnapshot(tx, claim, false)
		if err != nil {
			return nil, err
		}
		var plan types.WikiIngestPlan
		if err := tx.
			Select(
				"pending_op_id", "tenant_id", "knowledge_base_id", "knowledge_id", "op", "attempt", "source_attempt",
			).
			Where("pending_op_id = ?", claim.PendingOpID).Take(&plan).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, types.ErrWikiProgressPlanMissing
			}
			return nil, err
		}
		if plan.TenantID != claim.TenantID || plan.KnowledgeBaseID != claim.KnowledgeBaseID ||
			plan.KnowledgeID != claim.KnowledgeID || plan.Op != claim.Op || plan.Attempt != claim.Attempt {
			return nil, types.ErrWikiProgressClaimLost
		}
		if claim.Op == wikiProgressIngestOp && current > plan.SourceAttempt {
			return nil, types.ErrWikiProgressOwnerGone
		}
		var page types.WikiIngestPageProgress
		if err := wikiProgressRowLock(tx, "UPDATE").
			Where("pending_op_id = ? AND slug = ?", claim.PendingOpID, slug).Take(&page).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, types.ErrWikiProgressPlanMissing
			}
			return nil, err
		}
		pages = append(pages, page)
	}
	return pages, nil
}

// newWikiPageLock rejects a commit without a slug or without claims before any
// row is read.
func newWikiPageLock(commit types.WikiPageProgressCommit) (*wikiClaimLock, error) {
	if strings.TrimSpace(commit.Slug) == "" {
		return nil, types.ErrWikiProgressPlanMissing
	}
	return newWikiClaimLock(commit.Claims)
}

// pageSteps authorizes one slug commit: owners first, then the queue rows, the
// plan and the requested receipts on the control plane. The work callback runs
// inside the same control step that holds the queue row locks, so a caller may
// read and write receipts atomically; a cross-plane caller captures what it
// needs for its later steps instead.
func (l *wikiClaimLock) pageSteps(
	slug string,
	work func(control *gorm.DB, claims []types.WikiProgressClaim, pages []types.WikiIngestPageProgress) error,
) []planeStep {
	return append(l.ownerSteps(), l.claimStep(func(control *gorm.DB) error {
		pages, err := readWikiPageProgressTx(control, l.ordered, slug)
		if err != nil {
			return err
		}
		return work(control, l.ordered, pages)
	}))
}

// readWikiPlanTx 只在持有对应队列行锁时调用，因此计划和回执来自同一轮稳定状态。
func readWikiPlanTx(tx *gorm.DB, claim types.WikiProgressClaim) (*types.WikiIngestPlanState, error) {
	state := &types.WikiIngestPlanState{}
	var plan types.WikiIngestPlan
	if err := tx.Where("pending_op_id = ?", claim.PendingOpID).Take(&plan).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return state, nil
		}
		return nil, err
	}
	if plan.TenantID != claim.TenantID || plan.KnowledgeBaseID != claim.KnowledgeBaseID ||
		plan.KnowledgeID != claim.KnowledgeID || plan.Op != claim.Op || plan.Attempt != claim.Attempt {
		return nil, types.ErrWikiProgressClaimLost
	}
	state.Plan = &plan
	if err := tx.Where("pending_op_id = ?", claim.PendingOpID).Order("slug ASC").Find(&state.Pages).Error; err != nil {
		return nil, err
	}
	return state, nil
}

// wikiSourceAttemptSnapshot 在源代次屏障、归属与队列行锁内核对代次；允许 span 清理后代次降低。
func wikiSourceAttemptSnapshot(tx *gorm.DB, claim types.WikiProgressClaim, allowUnbound bool) (int, error) {
	if claim.SourceAttempt < types.WikiSourceAttemptUnbound ||
		(claim.SourceAttempt == types.WikiSourceAttemptUnbound && !allowUnbound) {
		return 0, types.ErrWikiProgressClaimLost
	}
	if claim.Op != wikiProgressIngestOp {
		return 0, nil
	}
	var current int
	err := tx.Table("knowledge_processing_spans").Select("COALESCE(MAX(attempt), 0)").
		Where("knowledge_id = ?", claim.KnowledgeID).Scan(&current).Error
	if err != nil {
		return 0, err
	}
	if (claim.Attempt > 0 && current > claim.Attempt) ||
		(claim.SourceAttempt >= 0 && current > claim.SourceAttempt) {
		return 0, types.ErrWikiProgressOwnerGone
	}
	return current, nil
}

// readWikiPlanSnapshotTx 将计划绑定到 Map 前观察的代次，禁止失败 scrub 后重新接受新解析的旧任务。
func readWikiPlanSnapshotTx(
	tx *gorm.DB,
	claim types.WikiProgressClaim,
	allowUnbound bool,
) (*types.WikiIngestPlanState, error) {
	current, err := wikiSourceAttemptSnapshot(tx, claim, allowUnbound)
	if err != nil {
		return nil, err
	}
	state, err := readWikiPlanTx(tx, claim)
	if err != nil {
		return nil, err
	}
	if claim.Op == wikiProgressIngestOp && state.Plan != nil && current > state.Plan.SourceAttempt {
		return nil, types.ErrWikiProgressOwnerGone
	}
	state.SourceAttempt = max(current, claim.Attempt)
	return state, nil
}

func (r *taskPendingOpsRepository) LoadWikiIngestPlan(
	ctx context.Context,
	claim types.WikiProgressClaim,
) (*types.WikiIngestPlanState, error) {
	lock, err := newWikiClaimLock([]types.WikiProgressClaim{claim})
	if err != nil {
		return nil, err
	}
	var state *types.WikiIngestPlanState
	steps := append(lock.ownerSteps(), lock.claimStep(func(control *gorm.DB) error {
		var err error
		state, err = readWikiPlanSnapshotTx(control, claim, true)
		return err
	}))
	if err := runPlaneSteps(ctx, r.router, r.db, lock.tenantID(), steps...); err != nil {
		return state, err
	}
	return state, nil
}

// enqueueWikiProgressHandoffBatch 将授权和交接批行的插入放在同一短事务。
// 每次交接都重新取得归属/领取锁；前一批成功或页面已发布不能授权后续失主写入。
func (r *taskPendingOpsRepository) enqueueWikiProgressHandoffBatch(
	ctx context.Context, ops []*types.TaskPendingOp, claims []types.WikiProgressClaim,
) (bool, error) {
	if len(ops) == 0 || ops[0].TaskType != types.TypeWikiFinalize {
		return false, types.ErrWikiProgressClaimLost
	}
	lock, err := newWikiClaimLock(claims)
	if err != nil {
		return false, err
	}
	steps := append(lock.ownerSteps(), lock.claimStep(func(tx *gorm.DB) error {
		ordered := lock.ordered
		fresh := make(map[string]bool)
		wanted := make(map[string]bool)
		for _, op := range ops {
			if op.Op == "slug" {
				wanted[op.DedupKey] = true
			}
		}
		retract := false
		for _, claim := range ordered {
			if ops[0].TenantID != claim.TenantID || ops[0].ScopeID != claim.KnowledgeBaseID {
				return types.ErrWikiProgressClaimLost
			}
			state, err := readWikiPlanSnapshotTx(tx, claim, false)
			if err != nil {
				return err
			}
			if state.Plan == nil {
				return types.ErrWikiProgressPlanMissing
			}
			retract = retract || claim.Op != "ingest"
			var slugs []string
			for _, page := range state.Pages {
				if wanted[page.Slug] && page.Applied && page.Changed && !page.HandedOff {
					fresh[page.Slug] = true
					slugs = append(slugs, page.Slug)
				}
			}
			if len(slugs) > 0 {
				if err := tx.Model(&types.WikiIngestPageProgress{}).
					Where("pending_op_id=? AND slug IN ?", claim.PendingOpID, slugs).
					Update("handed_off", true).Error; err != nil {
					return err
				}
			}
		}
		// Record handoff and queue rows atomically. Replaying settlement after
		// a restart may publish newly completed pages but never the same set.
		var pending []*types.TaskPendingOp
		for _, op := range ops {
			if op.Op == "slug" && !fresh[op.DedupKey] {
				continue
			}
			if op.Op == "change" && len(wanted) > 0 && len(fresh) == 0 && !retract {
				continue
			}
			pending = append(pending, op)
		}
		if len(pending) == 0 {
			return nil
		}
		if len(pending) == 1 {
			return tx.Create(pending[0]).Error
		}
		return tx.CreateInBatches(pending, 100).Error
	}))
	err = runPlaneSteps(ctx, r.router, r.db, lock.tenantID(), steps...)
	return err == nil, err
}

// authorizeWikiPublication 在同一发布步骤内复验持久授权；不能把进程内版本目标当作当前领取权。
func authorizeWikiPublication(control *gorm.DB, publication types.WikiPagePublication) error {
	if publication.Claim.TenantID != publication.TenantID ||
		publication.Claim.KnowledgeBaseID != publication.KnowledgeBaseID {
		return types.ErrWikiProgressClaimLost
	}
	receipts, err := readWikiPageProgressTx(control, []types.WikiProgressClaim{publication.Claim}, publication.Slug)
	if err != nil {
		return err
	}
	receipt := receipts[0]
	if !receipt.Applied || !receipt.EffectsDone || !receipt.Changed ||
		receipt.PageID != publication.PageID || receipt.PageVersion != publication.PageVersion {
		return types.ErrWikiProgressIncomplete
	}
	return nil
}

func (r *taskPendingOpsRepository) SaveWikiIngestPlan(
	ctx context.Context,
	claim types.WikiProgressClaim,
	payload json.RawMessage,
	slugs []string,
) (*types.WikiIngestPlanState, error) {
	if !json.Valid(payload) {
		return nil, errors.New("wiki progress plan must contain valid JSON")
	}
	unique := make(map[string]struct{}, len(slugs))
	for _, slug := range slugs {
		if strings.TrimSpace(slug) == "" {
			return nil, errors.New("wiki progress slug is required")
		}
		unique[slug] = struct{}{}
	}
	orderedSlugs := make([]string, 0, len(unique))
	for slug := range unique {
		orderedSlugs = append(orderedSlugs, slug)
	}
	sort.Strings(orderedSlugs)
	var state *types.WikiIngestPlanState
	lock, err := newWikiClaimLock([]types.WikiProgressClaim{claim})
	if err != nil {
		return nil, err
	}
	steps := append(lock.ownerSteps(), lock.claimStep(func(tx *gorm.DB) error {
		existing, err := readWikiPlanSnapshotTx(tx, claim, false)
		if err != nil {
			return err
		}
		if existing.Plan != nil {
			state = existing
			return nil
		}
		plan := &types.WikiIngestPlan{
			PendingOpID: claim.PendingOpID, TenantID: claim.TenantID, KnowledgeBaseID: claim.KnowledgeBaseID,
			KnowledgeID: claim.KnowledgeID, Op: claim.Op, Attempt: claim.Attempt, SourceAttempt: claim.SourceAttempt,
			Payload: append(json.RawMessage(nil), payload...), CreatedAt: time.Now().UTC(),
		}
		if err := tx.Create(plan).Error; err != nil {
			return err
		}
		for _, slug := range orderedSlugs {
			page := &types.WikiIngestPageProgress{
				PendingOpID: claim.PendingOpID, Slug: slug,
				OldOutLinks: types.StringArray{}, NewOutLinks: types.StringArray{}, UpdatedAt: time.Now().UTC(),
			}
			if err := tx.Create(page).Error; err != nil {
				return err
			}
		}
		state, err = readWikiPlanSnapshotTx(tx, claim, false)
		return err
	}))
	if err := runPlaneSteps(ctx, r.router, r.db, lock.tenantID(), steps...); err != nil {
		return nil, err
	}
	return state, nil
}

// markWikiPagesApplied 只在页写同一逻辑步骤内使用，任何回执失败都会回滚页面和 revision。
func markWikiPagesApplied(
	tx *gorm.DB,
	claims []types.WikiProgressClaim,
	slug string,
	receipt types.WikiIngestPageProgress,
) error {
	ids := make([]int64, 0, len(claims))
	for _, claim := range claims {
		ids = append(ids, claim.PendingOpID)
	}
	oldLinks := receipt.OldOutLinks
	newLinks := receipt.NewOutLinks
	if oldLinks == nil {
		oldLinks = types.StringArray{}
	}
	if newLinks == nil {
		newLinks = types.StringArray{}
	}
	result := tx.Model(&types.WikiIngestPageProgress{}).
		Where("pending_op_id IN ? AND slug = ? AND applied = ?", ids, slug, false).
		Updates(map[string]interface{}{
			"applied": true, "effects_done": receipt.EffectsDone, "page_id": receipt.PageID,
			"page_version": receipt.PageVersion, "changed": receipt.Changed,
			"old_out_links": oldLinks, "new_out_links": newLinks, "updated_at": time.Now().UTC(),
		})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != int64(len(ids)) {
		return types.ErrWikiProgressAlreadyApplied
	}
	return nil
}

// withWikiPageProgressWrite 将主页面保存与所有贡献回执一起提交，不扩展普通页面写入的事务范围。
//
// 控制面授权（归属、队列行、计划与回执）先行，知识面按版本 CAS 写页面，控制面最后
// 标记回执。共享租户仍然只有一个事务，原子性与锁序完全不变；独立租户在页面已提交而
// 回执失败时只会留下“页面已写、回执未标”的状态，重试会被版本 CAS 拒绝，而不会重复应用。
//
// 回执最后标记同样是有意为之：先标回执再写页面会在页面写入失败时丢掉这次贡献。
// 独立租户留下的“页面已写、回执未标”由 housekeeping Sweep A 兜底——文档停在
// finalizing 超过阈值后会被置为失败并写明停滞位置，不会永久卡住。
func (r *wikiPageRepository) withWikiPageProgressWrite(
	ctx context.Context,
	page *types.WikiPage,
	create bool,
	write func(*gorm.DB) error,
) error {
	commit := types.WikiPageProgressCommitFromContext(ctx)
	if commit == nil {
		return errors.New("wiki progress commit context is required")
	}
	if page == nil || page.Slug != commit.Slug {
		return types.ErrWikiProgressClaimLost
	}
	lock, err := newWikiPageLock(*commit)
	if err != nil {
		return err
	}
	originalVersion := page.Version
	originalContributionVersion := page.ContributionVersion
	originalSnapshot := page.ProgressSnapshot
	originalInLinks := page.InLinks
	oldLinks := types.StringArray{}
	steps := lock.pageSteps(commit.Slug, func(
		_ *gorm.DB, claims []types.WikiProgressClaim, progress []types.WikiIngestPageProgress,
	) error {
		if page.TenantID != claims[0].TenantID || page.KnowledgeBaseID != claims[0].KnowledgeBaseID {
			return types.ErrWikiProgressClaimLost
		}
		for _, item := range progress {
			if item.Applied {
				return types.ErrWikiProgressAlreadyApplied
			}
		}
		return nil
	})
	steps = append(steps,
		dataStep(func(tx *gorm.DB) error {
			if !create {
				var previous types.WikiPage
				err := wikiProgressRowLock(tx, "UPDATE").
					Where("id = ? AND tenant_id = ? AND knowledge_base_id = ? AND slug = ?",
						page.ID, page.TenantID, page.KnowledgeBaseID, page.Slug).Take(&previous).Error
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return ErrWikiPageNotFound
				}
				if err != nil {
					return err
				}
				storedSnapshot, err := types.WikiPageProgressSnapshot(&previous)
				if err != nil {
					return err
				}
				if previous.Version != originalVersion || originalSnapshot == "" || storedSnapshot != originalSnapshot {
					return ErrWikiPageConflict
				}
				// 反链有独立的原子维护入口，不让主页面的旧快照覆盖它的新结果。
				page.InLinks = append(types.StringArray{}, previous.InLinks...)
				oldLinks = append(types.StringArray{}, previous.OutLinks...)
			}
			// 贡献行挂在页面上，与页面同处知识面；归属已在上一步的队列行锁内核对过。
			if len(commit.Contributions) > 0 {
				if err := prepareWikiContributions(tx, page, lock.ordered, commit.Contributions); err != nil {
					return err
				}
				page.ContributionVersion++
			}
			if err := write(tx); err != nil {
				return err
			}
			if err := writeWikiContributions(tx, page.ID, commit.Contributions); err != nil {
				return err
			}
			return refreshWikiPageProgressSnapshot(tx, page)
		}),
		controlStep(func(control *gorm.DB) error {
			return markWikiPagesApplied(control, lock.ordered, commit.Slug, types.WikiIngestPageProgress{
				PageID: page.ID, PageVersion: page.Version, Changed: true,
				OldOutLinks: oldLinks, NewOutLinks: page.OutLinks,
			})
		}),
	)
	err = runPlaneSteps(ctx, r.router, r.db, lock.tenantID(), steps...)
	if err != nil {
		page.Version = originalVersion
		page.ContributionVersion = originalContributionVersion
		page.ProgressSnapshot = originalSnapshot
		page.InLinks = originalInLinks
	}
	return err
}

// refreshWikiPageProgressSnapshot 从实际落库字段生成新快照，避免把 UpdateMeta 未写的正文算进来。
func refreshWikiPageProgressSnapshot(tx *gorm.DB, page *types.WikiPage) error {
	var stored types.WikiPage
	if err := tx.Unscoped().Where("id = ?", page.ID).Take(&stored).Error; err != nil {
		return err
	}
	snapshot, err := types.WikiPageProgressSnapshot(&stored)
	if err != nil {
		return err
	}
	page.ProgressSnapshot = snapshot
	return nil
}

// ReconcileWikiPageProgressInLink 在短事务内按当前出链维护一个反链，不覆盖目标的其他元数据。
func (r *wikiPageRepository) ReconcileWikiPageProgressInLink(
	ctx context.Context,
	tenantID uint64,
	kbID, sourceID, sourceSlug, targetID, targetSlug string,
) error {
	// 只有 wiki_pages 参与，因此整段都在知识面事务内完成。
	data, err := dbForTenant(ctx, r.router, r.db, tenantID)
	if err != nil {
		return err
	}
	return data.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		ids := []string{sourceID}
		if targetID != sourceID {
			ids = append(ids, targetID)
		}
		sort.Strings(ids)
		pages := make(map[string]*types.WikiPage, len(ids))
		// 固定页面 ID 锁序，使相互引用的页面和多个来源的收尾可以安全并发。
		for _, id := range ids {
			var page types.WikiPage
			err := wikiProgressRowLock(tx, "UPDATE").
				Where("id = ? AND tenant_id = ? AND knowledge_base_id = ?", id, tenantID, kbID).
				Take(&page).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrWikiPageNotFound
			}
			if err != nil {
				return err
			}
			pages[id] = &page
		}
		source, target := pages[sourceID], pages[targetID]
		if source.Slug != sourceSlug || target.Slug != targetSlug {
			return ErrWikiPageNotFound
		}
		linked := false
		for _, slug := range source.OutLinks {
			linked = linked || slug == targetSlug
		}
		present := false
		for _, slug := range target.InLinks {
			present = present || slug == sourceSlug
		}
		if linked == present {
			return nil
		}
		links := make(types.StringArray, 0, len(target.InLinks)+1)
		for _, slug := range target.InLinks {
			if slug != sourceSlug {
				links = append(links, slug)
			}
		}
		if linked {
			links = append(links, sourceSlug)
		}
		result := tx.Model(&types.WikiPage{}).
			Where("id = ? AND tenant_id = ? AND knowledge_base_id = ? AND slug = ?",
				targetID, tenantID, kbID, targetSlug).
			Updates(map[string]interface{}{"in_links": links, "updated_at": time.Now().UTC()})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrWikiPageNotFound
		}
		return nil
	})
}

// Reuse the same owner, source-attempt and epoch checks as page writes. The
// query reads plan identity columns and one receipt, even for very large plans.
func (r *taskPendingOpsRepository) LoadWikiPageReceipt(
	ctx context.Context, claim types.WikiProgressClaim, slug string,
) (receipt types.WikiIngestPageProgress, err error) {
	lock, err := newWikiPageLock(types.WikiPageProgressCommit{
		Claims: []types.WikiProgressClaim{claim}, Slug: slug,
	})
	if err != nil {
		return receipt, err
	}
	steps := lock.pageSteps(slug, func(
		_ *gorm.DB, _ []types.WikiProgressClaim, pages []types.WikiIngestPageProgress,
	) error {
		receipt = pages[0]
		return nil
	})
	err = runPlaneSteps(ctx, r.router, r.db, lock.tenantID(), steps...)
	return receipt, err
}

func (r *taskPendingOpsRepository) CompleteWikiPageNoop(
	ctx context.Context,
	commit types.WikiPageProgressCommit,
) error {
	lock, err := newWikiPageLock(commit)
	if err != nil {
		return err
	}
	steps := lock.pageSteps(commit.Slug, func(
		control *gorm.DB, claims []types.WikiProgressClaim, pages []types.WikiIngestPageProgress,
	) error {
		for _, page := range pages {
			if page.Applied {
				return types.ErrWikiProgressAlreadyApplied
			}
		}
		return markWikiPagesApplied(control, claims, commit.Slug, types.WikiIngestPageProgress{EffectsDone: true})
	})
	return runPlaneSteps(ctx, r.router, r.db, lock.tenantID(), steps...)
}

func (r *taskPendingOpsRepository) FinishWikiPageEffects(
	ctx context.Context,
	commit types.WikiPageProgressCommit,
) error {
	lock, err := newWikiPageLock(commit)
	if err != nil {
		return err
	}
	steps := lock.pageSteps(commit.Slug, func(
		control *gorm.DB, claims []types.WikiProgressClaim, pages []types.WikiIngestPageProgress,
	) error {
		for _, page := range pages {
			if !page.Applied {
				return types.ErrWikiProgressIncomplete
			}
		}
		ids := make([]int64, 0, len(claims))
		for _, claim := range claims {
			ids = append(ids, claim.PendingOpID)
		}
		return control.Model(&types.WikiIngestPageProgress{}).
			Where("pending_op_id IN ? AND slug = ?", ids, commit.Slug).
			Updates(map[string]interface{}{"effects_done": true, "updated_at": time.Now().UTC()}).Error
	})
	return runPlaneSteps(ctx, r.router, r.db, lock.tenantID(), steps...)
}

func (r *taskPendingOpsRepository) ReleaseWikiIngestClaims(
	ctx context.Context,
	claims []types.WikiProgressClaim,
) error {
	if len(claims) == 0 {
		return nil
	}
	ordered, err := orderedWikiClaims(claims)
	if err != nil {
		return err
	}
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, claim := range ordered {
			if _, err := lockWikiClaim(tx, claim); err != nil {
				if errors.Is(err, types.ErrWikiProgressClaimLost) {
					continue
				}
				return err
			}
			if err := tx.Model(&types.TaskPendingOp{}).
				Where("id = ? AND claim_epoch = ?", claim.PendingOpID, claim.Epoch).
				Update("claimed_at", nil).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *taskPendingOpsRepository) IncrWikiIngestFailCount(
	ctx context.Context,
	claim types.WikiProgressClaim,
) (int, error) {
	var count int
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if _, err := orderedWikiClaims([]types.WikiProgressClaim{claim}); err != nil {
			return err
		}
		row, err := lockWikiClaim(tx, claim)
		if err != nil {
			return err
		}
		count = row.FailCount + 1
		return tx.Model(&types.TaskPendingOp{}).
			Where("id = ? AND claim_epoch = ?", claim.PendingOpID, claim.Epoch).Update("fail_count", count).Error
	})
	return count, err
}

func (r *taskPendingOpsRepository) SettleWikiIngestClaim(
	ctx context.Context,
	claim types.WikiProgressClaim,
	finalize,
	discard bool,
) (bool, error) {
	return r.settleWikiClaim(ctx, claim, finalize, discard, "", nil)
}

func (r *taskPendingOpsRepository) FailWikiIngestClaim(
	ctx context.Context, claim types.WikiProgressClaim, reason string, fallback *types.WikiIngestPlanState,
) (bool, error) {
	if claim.Op == wikiProgressIngestOp {
		// Commit the stop decision independently. If archival or the source
		// counter fails, another delivery can only finish this transaction.
		err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if _, err := lockWikiClaim(tx, claim); err != nil {
				return err
			}
			var previous types.WikiIngestResult
			if err := wikiResult(tx, claim).Select("status", "last_error", "checkpoint").
				Take(&previous).Error; err != nil {
				return err
			}
			if previous.Status == "stopping" {
				reason = previous.LastError
				if len(previous.Checkpoint) > 0 {
					return json.Unmarshal(previous.Checkpoint, &fallback)
				}
				return nil
			}
			fields := map[string]any{"status": "stopping", "last_error": reason}
			if fallback != nil {
				raw, err := json.Marshal(fallback)
				if err != nil {
					return err
				}
				fields["checkpoint"] = json.RawMessage(raw)
			}
			return wikiResult(tx, claim).Updates(fields).Error
		})
		if errors.Is(err, types.ErrWikiProgressClaimLost) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	return r.settleWikiClaim(ctx, claim, claim.Op == wikiProgressIngestOp, true, reason, fallback)
}

// settleWikiClaim 消费队列行并在需要时释放文档的子任务计数。
//
// 队列行、计划、回执和结果都在控制面，计数在知识面。共享租户仍然只有一个事务；
// 独立租户先在控制面完成结算（结果、队列删除），再在知识面释放计数，因此释放失败
// 只会留下一个停在 finalizing 的文档，而不会重复释放新一轮的计数。
//
// 控制面先提交是有意为之：反过来（先释放计数再结算）一旦结算失败，就会把新一轮解析
// 的计数提前扣掉，造成的损失无法自动修复。停在 finalizing 的文档由 housekeeping
// Sweep A 兜底——它把长时间停在 pending/processing/finalizing 的行置为失败并写明
// 停滞位置，不会永久卡住。
func (r *taskPendingOpsRepository) settleWikiClaim(
	ctx context.Context, claim types.WikiProgressClaim, finalize, discard bool, reason string,
	fallback *types.WikiIngestPlanState,
) (bool, error) {
	if _, err := orderedWikiClaims([]types.WikiProgressClaim{claim}); err != nil {
		return false, err
	}
	settled := false
	shouldFinalize := false
	// fenceAttempt is the source attempt observed under the control-plane
	// fence; the data step declines to drain a counter a newer one stamped.
	fenceAttempt := 0
	steps := make([]planeStep, 0, 4)
	if finalize {
		steps = append(steps,
			controlStep(func(control *gorm.DB) error {
				return lockWikiSourceAttempts(control, []types.WikiProgressClaim{claim})
			}),
			dataStep(func(data *gorm.DB) error {
				// 与页面提交保持“源代次 → 文档 → 队列”锁序。
				var owner struct{ ID string }
				err := wikiProgressRowLock(
					data.Unscoped().Model(&types.Knowledge{}).Select("id").
						Where("id = ? AND tenant_id = ? AND knowledge_base_id = ?",
							claim.KnowledgeID, claim.TenantID, claim.KnowledgeBaseID),
					"UPDATE",
				).Take(&owner).Error
				if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
					return err
				}
				return nil
			}),
		)
	}
	steps = append(steps, controlStep(func(control *gorm.DB) error {
		if finalize {
			// 独立租户的前一个控制面步骤已经提交，这里必须重新取得源代次屏障，
			// 否则两个步骤之间落地的新解析可以放行一次过期的结算。
			if err := lockWikiSourceAttempts(control, []types.WikiProgressClaim{claim}); err != nil {
				return err
			}
		}
		row, err := lockWikiClaim(control, claim)
		if err != nil {
			if errors.Is(err, types.ErrWikiProgressClaimLost) {
				return nil
			}
			return err
		}
		localFinalize := finalize
		if finalize {
			current, err := wikiSourceAttemptSnapshot(control, claim, false)
			fenceAttempt = current
			if err != nil {
				if !errors.Is(err, types.ErrWikiProgressOwnerGone) {
					return err
				}
				// 事务外的代次检查之后仍可能开始重建；只清旧任务，不能释放新一轮计数。
				localFinalize = false
			}
		}
		if !discard || (reason != "" && (!finalize || localFinalize)) {
			state, err := readWikiPlanTx(control, claim)
			if err != nil {
				return err
			}
			if !discard && state.Plan == nil {
				return types.ErrWikiProgressPlanMissing
			}
			if reason != "" && state.Plan == nil && fallback != nil {
				state = fallback
			}
			if localFinalize || reason != "" {
				if err := saveWikiOutcome(control, claim, row, state, reason); err != nil {
					return err
				}
			}
			for _, page := range state.Pages {
				if !discard && (!page.Applied || !page.EffectsDone) {
					return types.ErrWikiProgressIncomplete
				}
			}
		}
		shouldFinalize = localFinalize
		result := control.Where("id = ? AND claim_epoch = ?", claim.PendingOpID, claim.Epoch).
			Delete(&types.TaskPendingOp{})
		if result.Error != nil {
			return result.Error
		}
		settled = result.RowsAffected == 1
		return nil
	}))
	steps = append(steps, dataStep(func(data *gorm.DB) error {
		if !shouldFinalize {
			return nil
		}
		// 独立租户的控制面步骤已先提交：两步之间落地并盖章的新解析拥有计数，
		// 过期的结算不能扣减它。共享租户同一事务内持锁，这里不会命中。
		if err := fenceParseAttempt(data, claim.KnowledgeID, fenceAttempt); err != nil {
			if errors.Is(err, errSkipParseOwner) {
				return nil
			}
			return err
		}
		// scope 条件随查询传入现有结算助手，避免仅凭全局文档 ID 跨归属扣计数。
		// 两条 UPDATE 各自复制语句，保留归属限制，避免扣减条件污染状态晋升。
		scoped := data.Where("tenant_id = ? AND knowledge_base_id = ?", claim.TenantID, claim.KnowledgeBaseID).
			Session(&gorm.Session{})
		_, err := finalizeSubtask(scoped, claim.KnowledgeID)
		return err
	}))
	if err := runPlaneSteps(ctx, r.router, r.db, claim.TenantID, steps...); err != nil {
		return false, err
	}
	return settled, nil
}
