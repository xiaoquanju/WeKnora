package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	apprepo "github.com/Tencent/WeKnora/internal/application/repository"
	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
)

// DocumentProgressService joins existing durable state for the system task console.
//
// Knowledge bases, workspaces, spans, queue rows and the dead-letter archive
// live on the control plane, next to every shared workspace's documents, so
// those documents are filtered and paged by one SQL statement
// (document_progress_sql.go). A dedicated workspace's documents live in its
// own database, which no statement can join, so they are read on their own,
// judged in memory and merged with the control-plane page.
type DocumentProgressService struct {
	// db is the control-plane handle: knowledge bases, tenants, spans, pending
	// ops and dead letters.
	db     *gorm.DB
	router interfaces.DataPlaneRouter
	task   interfaces.TaskEnqueuer
}

// NewDocumentProgressService uses the existing queue and processing tables without a separate progress store.
func NewDocumentProgressService(db *gorm.DB, task interfaces.TaskEnqueuer) *DocumentProgressService {
	return &DocumentProgressService{db: db, task: task}
}

// NewDocumentProgressServiceWithRouter reads documents from the knowledge plane
// each tenant owns. A nil router keeps every tenant on the control-plane
// database.
func NewDocumentProgressServiceWithRouter(
	db *gorm.DB, router interfaces.DataPlaneRouter, task interfaces.TaskEnqueuer,
) *DocumentProgressService {
	return &DocumentProgressService{db: db, router: router, task: task}
}

// DocumentProgressFilter selects documents independently of the live Redis queues.
type DocumentProgressFilter struct {
	KnowledgeBaseID string
	Search          string
	Status          string
	Page            int
	PageSize        int
}

// Valid bounds pagination and search work for this platform-wide view.
func (f DocumentProgressFilter) Valid() bool {
	return f.Page >= 1 && f.Page <= 10000 && f.PageSize >= 1 && f.PageSize <= 100 &&
		utf8.RuneCountInString(f.Search) <= 200 && len(f.KnowledgeBaseID) <= 64 &&
		(f.Status == "all" || f.Status == "unfinished" || f.Status == "failed" || f.Status == "completed")
}

// DocumentStageProgress contains metadata only; span prompts and outputs stay private.
type DocumentStageProgress struct {
	Name       string     `json:"name"`
	Status     string     `json:"status"`
	ErrorCode  string     `json:"error_code,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

// DocumentProgress separates document ingestion, Wiki work, and historical failures.
type DocumentProgress struct {
	ID                string                  `json:"id"`
	TenantID          uint64                  `json:"tenant_id"`
	KnowledgeBaseID   string                  `json:"knowledge_base_id"`
	KnowledgeBaseName string                  `json:"knowledge_base_name"`
	Title             string                  `json:"title"`
	ParseStatus       string                  `json:"parse_status"`
	IngestionStatus   string                  `json:"ingestion_status"`
	Attempt           int                     `json:"attempt"`
	WikiStatus        string                  `json:"wiki_status"`
	WikiPending       int64                   `json:"wiki_pending"`
	WikiRetries       int                     `json:"wiki_retries"`
	FailureCount      int64                   `json:"failure_count"`
	CanStart          bool                    `json:"can_start"`
	Stages            []DocumentStageProgress `json:"stages" gorm:"-"`
	UpdatedAt         time.Time               `json:"updated_at"`
	wikiEnabled       bool
}

// DocumentProgressResponse is one page of durable document metadata.
type DocumentProgressResponse struct {
	Documents []DocumentProgress `json:"documents"`
	Total     int64              `json:"total"`
	Page      int                `json:"page"`
	PageSize  int                `json:"page_size"`
	// UnavailableTenants lists dedicated workspaces whose database could not
	// be reached. Their documents are missing from this page; the console says
	// so instead of failing for every other workspace.
	UnavailableTenants []uint64 `json:"unavailable_tenants,omitempty"`
}

// progressInBatch bounds IN lists against control-plane tables: the console
// may resolve state for tens of thousands of documents, and PostgreSQL caps a
// statement at 65535 bind parameters.
const progressInBatch = 1000

// inBatches calls fn for consecutive slices of at most progressInBatch items.
func inBatches[T any](items []T, fn func([]T) error) error {
	for start := 0; start < len(items); start += progressInBatch {
		end := start + progressInBatch
		if end > len(items) {
			end = len(items)
		}
		if err := fn(items[start:end]); err != nil {
			return err
		}
	}
	return nil
}

// DocumentFailure is a bounded projection of an immutable dead-letter record.
type DocumentFailure struct {
	ID        int64     `json:"id"`
	TaskType  string    `json:"task_type"`
	LastError string    `json:"last_error"`
	FailCount int       `json:"fail_count"`
	FailedAt  time.Time `json:"failed_at"`
}

// DocumentProgressDetail keeps current stages separate from the original failure archive.
type DocumentProgressDetail struct {
	Document        DocumentProgress  `json:"document"`
	Failures        []DocumentFailure `json:"failures"`
	HasMoreFailures bool              `json:"has_more_failures"`
}

// documentProgressTypes are the document kinds the console lists.
var documentProgressTypes = []string{"file", "url", "file_url", "manual", "passage"}

func escapeLikePattern(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

// progressDocumentRow is the knowledge-plane projection of one document.
type progressDocumentRow struct {
	ID              string    `gorm:"column:id"`
	TenantID        uint64    `gorm:"column:tenant_id"`
	KnowledgeBaseID string    `gorm:"column:knowledge_base_id"`
	Title           string    `gorm:"column:title"`
	FileName        string    `gorm:"column:file_name"`
	ParseStatus     string    `gorm:"column:parse_status"`
	UpdatedAt       time.Time `gorm:"column:updated_at"`
	CreatedAt       time.Time `gorm:"column:created_at"`
}

// displayTitle reproduces the former `COALESCE(NULLIF(k.title, <empty>), k.file_name)`.
func (r progressDocumentRow) displayTitle() string {
	if r.Title != "" {
		return r.Title
	}
	return r.FileName
}

// progressSpanRow is the control-plane projection of one span row.
type progressSpanRow struct {
	ID          int64      `gorm:"column:id"`
	KnowledgeID string     `gorm:"column:knowledge_id"`
	Attempt     int        `gorm:"column:attempt"`
	Name        string     `gorm:"column:name"`
	Kind        string     `gorm:"column:kind"`
	Status      string     `gorm:"column:status"`
	ErrorCode   string     `gorm:"column:error_code"`
	StartedAt   *time.Time `gorm:"column:started_at"`
	FinishedAt  *time.Time `gorm:"column:finished_at"`
	UpdatedAt   time.Time  `gorm:"column:updated_at"`
}

// settledAt reproduces `COALESCE(s.finished_at, s.updated_at)`.
func (s progressSpanRow) settledAt() time.Time {
	if s.FinishedAt != nil {
		return *s.FinishedAt
	}
	return s.UpdatedAt
}

// progressDocumentState is every control-plane fact one document's console view
// is derived from. Each field used to be a correlated subquery of the single
// cross-plane statement.
type progressDocumentState struct {
	kb          *types.KnowledgeBase
	attempt     int
	spans       []progressSpanRow
	pendingOps  []types.TaskPendingOp
	deadLetters []types.TaskDeadLetter
}

// progressOpPayload is the durable Wiki payload the console matches on.
type progressOpPayload struct {
	Op          string          `json:"op"`
	KnowledgeID string          `json:"knowledge_id"`
	Attempt     json.RawMessage `json:"attempt"`
}

// payloadAttemptText reproduces `COALESCE(CAST(json_extract(payload,'$.attempt')
// AS TEXT),'0')`: a missing or null field reads as "0", a number or string
// keeps its textual form.
func payloadAttemptText(raw json.RawMessage) string {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return "0"
	}
	if strings.HasPrefix(text, `"`) {
		var decoded string
		if err := json.Unmarshal(raw, &decoded); err == nil {
			return decoded
		}
		return "0"
	}
	return text
}

func decodeProgressPayload(raw []byte) progressOpPayload {
	var payload progressOpPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return progressOpPayload{}
	}
	return payload
}

// matchesFailure reproduces documentFailureSQL for one document.
func matchesFailure(doc progressDocumentRow, letter types.TaskDeadLetter) bool {
	if letter.TenantID != doc.TenantID {
		return false
	}
	if letter.Scope == types.TaskScopeKnowledgeBase {
		return letter.ScopeID == doc.KnowledgeBaseID && letter.RelatedID == doc.ID
	}
	if letter.Scope == types.TaskScopeKnowledge {
		return letter.ScopeID == doc.ID
	}
	return false
}

// matchesPending reproduces pendingSQL for one document at its current attempt.
func matchesPending(doc progressDocumentRow, op types.TaskPendingOp, attempt int) bool {
	if op.TaskType != types.TypeWikiIngest || op.Scope != types.TaskScopeKnowledgeBase || op.Op != "ingest" {
		return false
	}
	if op.TenantID != doc.TenantID || op.ScopeID != doc.KnowledgeBaseID || op.DedupKey != doc.ID {
		return false
	}
	payload := decodeProgressPayload(op.Payload)
	if payload.KnowledgeID != doc.ID || payload.Op != "ingest" {
		return false
	}
	attemptText := payloadAttemptText(payload.Attempt)
	return attemptText == "0" || attemptText == strconv.Itoa(attempt)
}

// currentWikiFailures reproduces currentWikiFailureSQL: the archived Wiki
// failures that belong to the document's current parse generation.
func (s *progressDocumentState) currentWikiFailures(doc progressDocumentRow) []types.TaskDeadLetter {
	var out []types.TaskDeadLetter
	attemptText := strconv.Itoa(s.attempt)
	for _, letter := range s.deadLetters {
		if !matchesFailure(doc, letter) || letter.TaskType != types.TypeWikiIngest {
			continue
		}
		payloadAttempt := payloadAttemptText(decodeProgressPayload(letter.Payload).Attempt)
		if payloadAttempt == attemptText {
			out = append(out, letter)
			continue
		}
		if payloadAttempt != "0" {
			continue
		}
		if s.attempt == 0 {
			out = append(out, letter)
			continue
		}
		// A legacy entry without an attempt only counts while nothing of the
		// current attempt started after it failed.
		superseded := false
		for _, span := range s.spans {
			if span.Attempt != s.attempt || span.StartedAt == nil {
				continue
			}
			if span.StartedAt.After(letter.FailedAt) {
				superseded = true
				break
			}
		}
		if !superseded {
			out = append(out, letter)
		}
	}
	return out
}

// wikiSpan returns the latest postprocess.wiki span of the current attempt.
func (s *progressDocumentState) wikiSpan() *progressSpanRow {
	var latest *progressSpanRow
	for i := range s.spans {
		span := s.spans[i]
		if span.Attempt != s.attempt || span.Name != "postprocess.wiki" {
			continue
		}
		if latest == nil || span.ID > latest.ID {
			copied := span
			latest = &copied
		}
	}
	return latest
}

// done reproduces the former `done` predicate.
func (s *progressDocumentState) done(doc progressDocumentRow) bool {
	span := s.wikiSpan()
	if span == nil {
		return false
	}
	if span.Status != types.SpanStatusDone && span.Status != types.SpanStatusSkipped {
		return false
	}
	settled := span.settledAt()
	for _, letter := range s.currentWikiFailures(doc) {
		if letter.FailedAt.After(settled) {
			return false
		}
	}
	return true
}

// failed reproduces the former `failed` predicate.
func (s *progressDocumentState) failed(doc progressDocumentRow) bool {
	if span := s.wikiSpan(); span != nil && span.Status == types.SpanStatusFailed {
		return true
	}
	return len(s.currentWikiFailures(doc)) > 0
}

// pending reproduces the former `pending` predicate.
func (s *progressDocumentState) pending(doc progressDocumentRow) bool {
	for _, op := range s.pendingOps {
		if matchesPending(doc, op, s.attempt) {
			return true
		}
	}
	return false
}

// stages reproduces the former stage projection: the latest span per name of
// the current attempt, in insertion order.
func (s *progressDocumentState) stages() []progressSpanRow {
	latest := make(map[string]progressSpanRow)
	for _, span := range s.spans {
		if span.Attempt != s.attempt {
			continue
		}
		if span.Kind != types.SpanKindStage && span.Name != "postprocess.wiki" {
			continue
		}
		if current, ok := latest[span.Name]; !ok || span.ID > current.ID {
			latest[span.Name] = span
		}
	}
	out := make([]progressSpanRow, 0, len(latest))
	for _, span := range latest {
		out = append(out, span)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// failureCount reproduces the former failure_count subquery.
func (s *progressDocumentState) failureCount(doc progressDocumentRow) int64 {
	var count int64
	for _, letter := range s.deadLetters {
		if matchesFailure(doc, letter) {
			count++
		}
	}
	return count
}

// archivedWikiFailure reproduces the console's "current failure" override: a
// current-generation archive entry that no settled Wiki span of this attempt
// postdates.
func (s *progressDocumentState) archivedWikiFailure(doc progressDocumentRow) bool {
	failures := s.currentWikiFailures(doc)
	if len(failures) == 0 {
		return false
	}
	for _, letter := range failures {
		settled := false
		for _, span := range s.spans {
			if span.Attempt != s.attempt || span.Name != "postprocess.wiki" {
				continue
			}
			if span.Status != types.SpanStatusDone && span.Status != types.SpanStatusSkipped {
				continue
			}
			if !span.settledAt().Before(letter.FailedAt) {
				settled = true
				break
			}
		}
		if !settled {
			return true
		}
	}
	return false
}

// pendingSummary is the durable Wiki queue projection of one document.
type pendingSummary struct {
	pending int64
	retries int
	claimed bool
}

// pendingState reproduces the former pending aggregate: the matching op rows
// and whether any op for the same key is currently claimed.
func (s *progressDocumentState) pendingState(doc progressDocumentRow, stale time.Time) pendingSummary {
	var summary pendingSummary
	for _, op := range s.pendingOps {
		if matchesPending(doc, op, s.attempt) {
			summary.pending++
			if op.FailCount > summary.retries {
				summary.retries = op.FailCount
			}
			if op.ClaimedAt != nil && !op.ClaimedAt.Before(stale) {
				summary.claimed = true
			}
		}
		if op.TaskType != types.TypeWikiIngest || op.Scope != types.TaskScopeKnowledgeBase {
			continue
		}
		if op.TenantID != doc.TenantID || op.ScopeID != doc.KnowledgeBaseID || op.DedupKey != doc.ID {
			continue
		}
		if op.ClaimedAt != nil && !op.ClaimedAt.Before(stale) {
			summary.claimed = true
		}
	}
	return summary
}

// hasClaimedOp reports whether any op for this document's key is claimed, which
// StartWiki refuses to race.
func (s *progressDocumentState) hasClaimedOp(doc progressDocumentRow, stale time.Time) bool {
	for _, op := range s.pendingOps {
		if op.TaskType != types.TypeWikiIngest || op.Scope != types.TaskScopeKnowledgeBase {
			continue
		}
		if op.TenantID != doc.TenantID || op.ScopeID != doc.KnowledgeBaseID || op.DedupKey != doc.ID {
			continue
		}
		if op.ClaimedAt != nil && !op.ClaimedAt.Before(stale) {
			return true
		}
	}
	return false
}

// anchorOpID reproduces `MIN(p.id)` over the matching pending rows.
func (s *progressDocumentState) anchorOpID(doc progressDocumentRow) (int64, bool) {
	var anchor int64
	found := false
	for _, op := range s.pendingOps {
		if !matchesPending(doc, op, s.attempt) {
			continue
		}
		if !found || op.ID < anchor {
			anchor, found = op.ID, true
		}
	}
	return anchor, found
}

// statusMatches reproduces the former status WHERE clauses. The parse-status
// arm is pushed down to the knowledge plane; the Wiki arms need control-plane
// state and are evaluated here.
func (s *progressDocumentState) statusMatches(doc progressDocumentRow, status string) bool {
	wikiEnabled := s.kb != nil && s.kb.IsWikiAutoGenerateEnabled()
	pending := s.pending(doc)
	done := s.done(doc)
	switch status {
	case "unfinished":
		switch doc.ParseStatus {
		case types.ParseStatusPending, types.ParseStatusProcessing,
			types.ParseStatusFinalizing, types.ParseStatusFailed:
			return true
		}
		if doc.ParseStatus != types.ParseStatusCompleted && doc.ParseStatus != types.ParseStatusFinalizing {
			return false
		}
		return wikiEnabled && (pending || !done)
	case "failed":
		if doc.ParseStatus == types.ParseStatusFailed {
			return true
		}
		if doc.ParseStatus != types.ParseStatusCompleted && doc.ParseStatus != types.ParseStatusFinalizing {
			return false
		}
		return wikiEnabled && !pending && !done && s.failed(doc)
	case "completed":
		if doc.ParseStatus != types.ParseStatusCompleted {
			return false
		}
		return !wikiEnabled || (!pending && done)
	}
	return true
}

// List reads current attempts and their queue state.
func (s *DocumentProgressService) List(
	ctx context.Context, f DocumentProgressFilter,
) (*DocumentProgressResponse, error) {
	if !f.Valid() {
		return nil, errors.New("invalid document progress filter")
	}
	// A single-plane deployment still reads one consistent snapshot. With a
	// router the documents may live in another database, which no transaction
	// can span, so each plane is read on its own.
	if s.router != nil {
		return s.list(ctx, f, "")
	}
	var result *DocumentProgressResponse
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		reader := *s
		reader.db = tx
		var err error
		result, err = reader.list(ctx, f, "")
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return result, err
}

// documents reads the candidate documents of every plane that may hold id
// (every plane when id is empty). StartWiki uses it; the list pages the
// control plane in SQL instead.
func (s *DocumentProgressService) documents(
	ctx context.Context, f DocumentProgressFilter, id string,
) ([]progressDocumentRow, []uint64, error) {
	planes, err := s.planesFor(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	return s.planeDocuments(ctx, f, id, planes)
}

// planeDocuments reads the candidate documents of the given planes. Only the
// predicates that need no control-plane row are pushed down; the status is
// judged afterwards by statusMatches.
//
// unavailable lists dedicated workspaces whose plane could not be opened or
// queried. One broken workspace database must not take the console down for
// everyone, so it is reported instead of failing the page. A control-plane
// failure is returned.
func (s *DocumentProgressService) planeDocuments(
	ctx context.Context, f DocumentProgressFilter, id string, planes []apprepo.DataPlane,
) (rows []progressDocumentRow, unavailable []uint64, err error) {
	if len(planes) == 0 {
		return nil, nil, nil
	}
	search := strings.ToLower(strings.TrimSpace(f.Search))
	var pattern string
	var matchedKBs []string
	if search != "" {
		pattern = "%" + escapeLikePattern(search) + "%"
		// The knowledge-base name lives on the control plane, so its matches
		// are resolved first and then pushed down as an ID set.
		if err := s.db.WithContext(ctx).Model(&types.KnowledgeBase{}).
			Where(`LOWER(name) LIKE ? ESCAPE '\'`, pattern).
			Pluck("id", &matchedKBs).Error; err != nil {
			return nil, nil, err
		}
	}
	for _, plane := range planes {
		if !plane.Usable() {
			// One unreachable workspace database must not take the console down
			// for everyone; it is reported instead of silently dropped.
			logger.Warnf(ctx, "[DocumentProgress] knowledge plane of tenant %d is unavailable: %v",
				plane.TenantID, plane.Err)
			unavailable = append(unavailable, plane.TenantID)
			continue
		}
		q := plane.DB.WithContext(ctx).Model(&types.Knowledge{}).
			Select("id, tenant_id, knowledge_base_id, title, file_name, parse_status, updated_at, created_at").
			Where("type IN ?", documentProgressTypes)
		if plane.Dedicated() {
			q = q.Where("tenant_id = ?", plane.TenantID)
		}
		if f.KnowledgeBaseID != "" {
			q = q.Where("knowledge_base_id = ?", f.KnowledgeBaseID)
		}
		if id != "" {
			q = q.Where("id = ?", id)
		}
		if search != "" {
			// One parenthesised predicate: GORM would otherwise OR the
			// knowledge-base arm against every earlier AND clause.
			if len(matchedKBs) > 0 {
				q = q.Where(`(LOWER(title) LIKE ? ESCAPE '\' OR LOWER(file_name) LIKE ? ESCAPE '\'`+
					` OR knowledge_base_id IN ?)`, pattern, pattern, matchedKBs)
			} else {
				q = q.Where(`(LOWER(title) LIKE ? ESCAPE '\' OR LOWER(file_name) LIKE ? ESCAPE '\')`,
					pattern, pattern)
			}
		}
		switch f.Status {
		case "unfinished":
			q = q.Where("parse_status IN ?", []string{
				types.ParseStatusPending, types.ParseStatusProcessing,
				types.ParseStatusFinalizing, types.ParseStatusFailed,
				types.ParseStatusCompleted,
			})
		case "failed":
			q = q.Where("parse_status IN ?", []string{
				types.ParseStatusFailed, types.ParseStatusCompleted, types.ParseStatusFinalizing,
			})
		case "completed":
			q = q.Where("parse_status = ?", types.ParseStatusCompleted)
		}
		var planeRows []progressDocumentRow
		if err := q.Find(&planeRows).Error; err != nil {
			if !plane.Dedicated() {
				return nil, nil, err
			}
			logger.Warnf(ctx, "[DocumentProgress] knowledge plane of tenant %d failed to answer: %v",
				plane.TenantID, err)
			unavailable = append(unavailable, plane.TenantID)
			continue
		}
		rows = append(rows, planeRows...)
	}
	return rows, unavailable, nil
}

// planesFor returns the planes to read: every plane for a list, only the
// owning plane when one document ID is requested.
func (s *DocumentProgressService) planesFor(ctx context.Context, id string) ([]apprepo.DataPlane, error) {
	if id == "" || s.router == nil {
		return apprepo.DataPlanes(ctx, s.router, s.db)
	}
	db, tenantID, err := s.router.ForKnowledgeID(ctx, id)
	if err == nil && tenantID != 0 {
		var dedicated bool
		if _, dedicated, err = s.router.Dedicated(ctx, tenantID); err == nil && !dedicated {
			tenantID = 0
		}
	}
	if err == nil && tenantID == 0 {
		// A shared workspace's document is read by the control-plane SQL.
		return []apprepo.DataPlane{{DB: s.db}}, nil
	}
	return []apprepo.DataPlane{{DB: db, TenantID: tenantID, Err: err}}, nil
}

// loadStates resolves every control-plane fact the console needs for the given
// documents. Documents whose knowledge base or workspace is gone are dropped,
// reproducing the former inner joins.
func (s *DocumentProgressService) loadStates(
	ctx context.Context, docs []progressDocumentRow,
) (map[string]*progressDocumentState, error) {
	states := make(map[string]*progressDocumentState, len(docs))
	if len(docs) == 0 {
		return states, nil
	}
	ids := make([]string, 0, len(docs))
	kbIDs := make([]string, 0, len(docs))
	tenantIDs := make([]uint64, 0, len(docs))
	seenKB := make(map[string]struct{}, len(docs))
	seenTenant := make(map[uint64]struct{}, len(docs))
	for _, doc := range docs {
		states[doc.ID] = &progressDocumentState{}
		ids = append(ids, doc.ID)
		if _, ok := seenKB[doc.KnowledgeBaseID]; !ok {
			seenKB[doc.KnowledgeBaseID] = struct{}{}
			kbIDs = append(kbIDs, doc.KnowledgeBaseID)
		}
		if _, ok := seenTenant[doc.TenantID]; !ok {
			seenTenant[doc.TenantID] = struct{}{}
			tenantIDs = append(tenantIDs, doc.TenantID)
		}
	}

	control := s.db.WithContext(ctx)

	var kbs []types.KnowledgeBase
	if err := inBatches(kbIDs, func(batch []string) error {
		var part []types.KnowledgeBase
		if err := control.Select("id, tenant_id, name, indexing_strategy, wiki_config").
			Where("id IN ?", batch).Find(&part).Error; err != nil {
			return err
		}
		kbs = append(kbs, part...)
		return nil
	}); err != nil {
		return nil, err
	}
	kbByID := make(map[string]*types.KnowledgeBase, len(kbs))
	for i := range kbs {
		kbByID[kbs[i].ID] = &kbs[i]
	}

	var tenants []types.Tenant
	if err := inBatches(tenantIDs, func(batch []uint64) error {
		var part []types.Tenant
		if err := control.Select("id").Where("id IN ?", batch).Find(&part).Error; err != nil {
			return err
		}
		tenants = append(tenants, part...)
		return nil
	}); err != nil {
		return nil, err
	}
	aliveTenants := make(map[uint64]struct{}, len(tenants))
	for _, tenant := range tenants {
		aliveTenants[tenant.ID] = struct{}{}
	}

	type attemptRow struct {
		KnowledgeID string `gorm:"column:knowledge_id"`
		Attempt     int    `gorm:"column:attempt"`
	}
	var letters []types.TaskDeadLetter
	if err := inBatches(ids, func(batch []string) error {
		var attempts []attemptRow
		if err := control.Model(&types.KnowledgeProcessingSpan{}).
			Select("knowledge_id, MAX(attempt) AS attempt").
			Where("knowledge_id IN ?", batch).
			Group("knowledge_id").Scan(&attempts).Error; err != nil {
			return err
		}
		attemptValues := make([]int, 0, len(attempts))
		for _, row := range attempts {
			if state, ok := states[row.KnowledgeID]; ok {
				state.attempt = row.Attempt
			}
			attemptValues = append(attemptValues, row.Attempt)
		}
		if len(attemptValues) > 0 {
			var spans []progressSpanRow
			if err := control.Model(&types.KnowledgeProcessingSpan{}).
				Select("id, knowledge_id, attempt, name, kind, status, error_code, started_at, finished_at, updated_at").
				Where("knowledge_id IN ? AND attempt IN ?", batch, attemptValues).
				Order("id ASC").Find(&spans).Error; err != nil {
				return err
			}
			for _, span := range spans {
				state, ok := states[span.KnowledgeID]
				if !ok || span.Attempt != state.attempt {
					continue
				}
				state.spans = append(state.spans, span)
			}
		}

		var ops []types.TaskPendingOp
		if err := control.Model(&types.TaskPendingOp{}).
			Where("task_type = ? AND scope = ? AND dedup_key IN ?",
				types.TypeWikiIngest, types.TaskScopeKnowledgeBase, batch).
			Order("id ASC").Find(&ops).Error; err != nil {
			return err
		}
		for _, op := range ops {
			if state, ok := states[op.DedupKey]; ok {
				state.pendingOps = append(state.pendingOps, op)
			}
		}

		var part []types.TaskDeadLetter
		if err := control.Model(&types.TaskDeadLetter{}).
			Where("(scope = ? AND related_id IN ?) OR (scope = ? AND scope_id IN ?)",
				types.TaskScopeKnowledgeBase, batch, types.TaskScopeKnowledge, batch).
			Find(&part).Error; err != nil {
			return err
		}
		letters = append(letters, part...)
		return nil
	}); err != nil {
		return nil, err
	}
	docByID := make(map[string]progressDocumentRow, len(docs))
	for _, doc := range docs {
		docByID[doc.ID] = doc
	}
	for _, letter := range letters {
		// documentFailureSQL keys a KB-scoped entry on related_id and a
		// knowledge-scoped entry on scope_id, so the candidate document is
		// resolved by that column instead of scanning every row.
		key := letter.RelatedID
		if letter.Scope == types.TaskScopeKnowledge {
			key = letter.ScopeID
		}
		doc, ok := docByID[key]
		if !ok || !matchesFailure(doc, letter) {
			continue
		}
		if state, ok := states[doc.ID]; ok {
			state.deadLetters = append(state.deadLetters, letter)
		}
	}

	// The former inner joins dropped documents whose knowledge base or
	// workspace no longer exists, and required the KB to belong to the same
	// workspace as the document.
	for _, doc := range docs {
		state := states[doc.ID]
		kb, ok := kbByID[doc.KnowledgeBaseID]
		if !ok || kb.TenantID != doc.TenantID {
			delete(states, doc.ID)
			continue
		}
		if _, alive := aliveTenants[doc.TenantID]; !alive {
			delete(states, doc.ID)
			continue
		}
		state.kb = kb
	}
	return states, nil
}

func (s *DocumentProgressService) list(
	ctx context.Context, f DocumentProgressFilter, id string,
) (*DocumentProgressResponse, error) {
	result := &DocumentProgressResponse{Documents: []DocumentProgress{}, Page: f.Page, PageSize: f.PageSize}
	offset := (f.Page - 1) * f.PageSize
	if offset < 0 {
		return result, nil
	}
	planes, err := s.planesFor(ctx, id)
	if err != nil {
		return nil, err
	}
	readControl := false
	var dedicated []apprepo.DataPlane
	for _, plane := range planes {
		if plane.Dedicated() {
			dedicated = append(dedicated, plane)
		} else {
			readControl = true
		}
	}

	// Dedicated planes: read their candidates and judge the status in Go.
	dedicatedDocs, unavailable, err := s.planeDocuments(ctx, f, id, dedicated)
	if err != nil {
		return nil, err
	}
	result.UnavailableTenants = unavailable
	states, err := s.loadStates(ctx, dedicatedDocs)
	if err != nil {
		return nil, err
	}
	matched := make([]progressDocumentRow, 0, len(dedicatedDocs))
	for _, doc := range dedicatedDocs {
		if state, ok := states[doc.ID]; ok && state.statusMatches(doc, f.Status) {
			matched = append(matched, doc)
		}
	}

	// Control plane: filter, count and page in SQL. Alone it reads exactly the
	// page; next to dedicated planes it reads the first offset+size rows, the
	// most any page of the merged order can draw from it.
	var controlDocs []progressDocumentRow
	var controlTotal int64
	if readControl {
		controlOffset, controlLimit := offset, f.PageSize
		if len(dedicated) > 0 {
			controlOffset, controlLimit = 0, offset+f.PageSize
		}
		if controlDocs, controlTotal, err = s.controlDocuments(ctx, f, id, controlOffset, controlLimit); err != nil {
			return nil, err
		}
	}
	result.Total = controlTotal + int64(len(matched))

	if len(controlDocs) > 0 {
		controlStates, err := s.loadStates(ctx, controlDocs)
		if err != nil {
			return nil, err
		}
		for docID, state := range controlStates {
			states[docID] = state
		}
	}

	page := controlDocs
	if len(dedicated) > 0 {
		merged := make([]progressDocumentRow, 0, len(controlDocs)+len(matched))
		merged = append(append(merged, controlDocs...), matched...)
		sort.SliceStable(merged, func(i, j int) bool {
			if !merged[i].CreatedAt.Equal(merged[j].CreatedAt) {
				return merged[i].CreatedAt.After(merged[j].CreatedAt)
			}
			return merged[i].ID > merged[j].ID
		})
		if offset >= len(merged) {
			return result, nil
		}
		page = merged[offset:min(offset+f.PageSize, len(merged))]
	}
	stale := time.Now().UTC().Add(-wikiClaimLifetime())
	for _, doc := range page {
		state, ok := states[doc.ID]
		if !ok {
			// Its knowledge base or workspace went away between the two reads.
			continue
		}
		d := DocumentProgress{
			ID:                doc.ID,
			TenantID:          doc.TenantID,
			KnowledgeBaseID:   doc.KnowledgeBaseID,
			KnowledgeBaseName: state.kb.Name,
			Title:             doc.displayTitle(),
			ParseStatus:       doc.ParseStatus,
			UpdatedAt:         doc.UpdatedAt,
			Attempt:           state.attempt,
			FailureCount:      state.failureCount(doc),
			Stages:            []DocumentStageProgress{},
			IngestionStatus:   doc.ParseStatus,
			WikiStatus:        "not_started",
		}
		if doc.ParseStatus == types.ParseStatusCompleted || doc.ParseStatus == types.ParseStatusFinalizing {
			d.IngestionStatus = "ready"
		}
		d.wikiEnabled = state.kb.IsWikiAutoGenerateEnabled()
		if !d.wikiEnabled {
			d.WikiStatus = "disabled"
		}
		for _, stage := range state.stages() {
			d.Stages = append(d.Stages, DocumentStageProgress{
				Name:       stage.Name,
				Status:     stage.Status,
				ErrorCode:  stage.ErrorCode,
				FinishedAt: stage.FinishedAt,
			})
			if stage.Name == "postprocess.wiki" && d.wikiEnabled {
				switch stage.Status {
				case types.SpanStatusDone:
					d.WikiStatus = "completed"
				case types.SpanStatusSkipped:
					d.WikiStatus = "skipped"
				case types.SpanStatusFailed:
					d.WikiStatus = "failed"
				case types.SpanStatusRunning:
					d.WikiStatus = "processing"
				}
			}
		}
		if d.wikiEnabled && state.archivedWikiFailure(doc) {
			d.WikiStatus = "failed"
		}
		pending := state.pendingState(doc, stale)
		if pending.pending > 0 {
			d.WikiPending, d.WikiRetries = pending.pending, pending.retries
			if d.wikiEnabled {
				d.WikiStatus = "queued"
				if pending.retries > 0 {
					d.WikiStatus = "retrying"
				}
				if pending.claimed {
					d.WikiStatus = "processing"
				}
				d.CanStart = s.task != nil && !pending.claimed &&
					(doc.ParseStatus == types.ParseStatusCompleted || doc.ParseStatus == types.ParseStatusFinalizing)
			}
		}
		result.Documents = append(result.Documents, d)
	}
	return result, nil
}

// Detail includes the latest 50 original failure records for one live document.
func (s *DocumentProgressService) Detail(ctx context.Context, id string) (*DocumentProgressDetail, error) {
	if id == "" || !validWikiStartKnowledgeID(id) {
		return nil, errors.New("invalid knowledge ID")
	}
	var result *DocumentProgressDetail
	if s.router != nil {
		return s.detail(ctx, id)
	}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		reader := *s
		reader.db = tx
		var err error
		result, err = reader.detail(ctx, id)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return result, err
}

func (s *DocumentProgressService) detail(ctx context.Context, id string) (*DocumentProgressDetail, error) {
	page, err := s.list(ctx, DocumentProgressFilter{Status: "all", Page: 1, PageSize: 1}, id)
	if err != nil {
		return nil, err
	}
	if len(page.Documents) == 0 {
		if len(page.UnavailableTenants) > 0 {
			return nil, fmt.Errorf("knowledge plane of tenant %d is unavailable", page.UnavailableTenants[0])
		}
		return nil, gorm.ErrRecordNotFound
	}
	doc := page.Documents[0]
	result := &DocumentProgressDetail{Document: doc, Failures: []DocumentFailure{}}
	var letters []types.TaskDeadLetter
	if err := s.db.WithContext(ctx).Model(&types.TaskDeadLetter{}).
		Where("tenant_id = ? AND ((scope = ? AND scope_id = ? AND related_id = ?) OR (scope = ? AND scope_id = ?))",
			doc.TenantID, types.TaskScopeKnowledgeBase, doc.KnowledgeBaseID, id,
			types.TaskScopeKnowledge, id).
		Order("failed_at DESC, id DESC").Limit(51).Find(&letters).Error; err != nil {
		return nil, err
	}
	for _, letter := range letters {
		result.Failures = append(result.Failures, DocumentFailure{
			ID:        letter.ID,
			TaskType:  letter.TaskType,
			LastError: truncateRunes(letter.LastError, 2048),
			FailCount: letter.FailCount,
			FailedAt:  letter.FailedAt,
		})
	}
	result.HasMoreFailures = len(result.Failures) > 50
	if result.HasMoreFailures {
		result.Failures = result.Failures[:50]
	}
	return result, nil
}
