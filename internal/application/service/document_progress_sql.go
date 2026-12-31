package service

import (
	"context"
	"strings"

	"github.com/Tencent/WeKnora/internal/database/dialect"
	"github.com/Tencent/WeKnora/internal/types"
	"gorm.io/gorm"
)

// The control plane holds every shared workspace's documents next to the
// knowledge bases, workspaces, spans, queue rows and dead letters they are
// judged by, so its part of the console is one SQL statement: status filter,
// COUNT and OFFSET/LIMIT all run in the database. Only dedicated planes, whose
// documents live in another database, are judged in Go (statusMatches).
//
// The two must agree; TestDocumentProgressSQLMatchesGoStatus runs both on the
// same rows.

// controlProgressColumns projects a control-plane document onto
// progressDocumentRow.
const controlProgressColumns = `k.id,k.tenant_id,k.knowledge_base_id,k.title,k.file_name,` +
	`k.parse_status,k.updated_at,k.created_at`

const documentAttemptSQL = `(SELECT COALESCE(MAX(a.attempt),0)
 FROM knowledge_processing_spans a WHERE a.knowledge_id=k.id)`

func (s *DocumentProgressService) jsonText(column, key string) string {
	if dialect.IsSQLite(s.db) {
		return "json_extract(" + column + ",'$." + key + "')"
	}
	return column + "->>'" + key + "'"
}

// pendingSQL is matchesPending.
func (s *DocumentProgressService) pendingSQL() string {
	attempt := s.jsonText("p.payload", "attempt")
	return `p.task_type='wiki:ingest' AND p.scope='knowledge_base' AND p.op='ingest'
		AND p.tenant_id=k.tenant_id AND p.scope_id=k.knowledge_base_id AND p.dedup_key=k.id
		AND ` + s.jsonText("p.payload", "knowledge_id") + `=k.id
		AND ` + s.jsonText("p.payload", "op") + `='ingest'
		AND (COALESCE(CAST(` + attempt + ` AS TEXT),'0') IN ('0',CAST(` + documentAttemptSQL + ` AS TEXT)))`
}

// documentFailureSQL is matchesFailure.
func documentFailureSQL() string {
	return `d.tenant_id=k.tenant_id AND
		((d.scope='knowledge_base' AND d.scope_id=k.knowledge_base_id AND d.related_id=k.id)
		OR (d.scope='knowledge' AND d.scope_id=k.id))`
}

// currentWikiFailureSQL is progressDocumentState.currentWikiFailures.
func (s *DocumentProgressService) currentWikiFailureSQL() string {
	attempt := s.jsonText("d.payload", "attempt")
	return documentFailureSQL() + ` AND d.task_type='wiki:ingest' AND (
		COALESCE(CAST(` + attempt + ` AS TEXT),'0')=CAST(` + documentAttemptSQL + ` AS TEXT)
		OR (COALESCE(CAST(` + attempt + ` AS TEXT),'0')='0' AND (
			` + documentAttemptSQL + `=0
			OR NOT EXISTS(SELECT 1 FROM knowledge_processing_spans sa
				WHERE sa.knowledge_id=k.id AND sa.attempt=` + documentAttemptSQL + `
				AND sa.started_at IS NOT NULL AND sa.started_at>d.failed_at)
		))
	)`
}

// wikiAutoGenerateSQL is KnowledgeBase.IsWikiAutoGenerateEnabled.
func (s *DocumentProgressService) wikiAutoGenerateSQL() string {
	enabled := "COALESCE(CAST(" + s.jsonText("kb.indexing_strategy", "wiki_enabled") +
		" AS TEXT), 'false') IN ('true','1')"
	var autoGen string
	if dialect.IsSQLite(s.db) {
		autoGen = "CASE WHEN kb.wiki_config IS NULL OR TRIM(kb.wiki_config)='' THEN 'true' " +
			"ELSE COALESCE(CAST(json_extract(kb.wiki_config,'$.auto_generate') AS TEXT), 'true') " +
			"END NOT IN ('false','0')"
	} else {
		autoGen = "COALESCE(CAST(" + s.jsonText("kb.wiki_config", "auto_generate") +
			" AS TEXT), 'true') NOT IN ('false','0')"
	}
	return "(" + enabled + " AND " + autoGen + ")"
}

// controlQuery selects the control plane's documents that match f, joined to
// their live knowledge base and workspace. statusMatches is its Go twin.
func (s *DocumentProgressService) controlQuery(ctx context.Context, f DocumentProgressFilter) *gorm.DB {
	wikiEnabled := s.wikiAutoGenerateSQL()
	pending := "EXISTS(SELECT 1 FROM task_pending_ops p WHERE " + s.pendingSQL() + ")"
	wikiSpan := `s.knowledge_id=k.id AND s.attempt=` + documentAttemptSQL + ` AND s.name='postprocess.wiki'
		AND s.id=(SELECT MAX(w.id) FROM knowledge_processing_spans w
		WHERE w.knowledge_id=k.id AND w.attempt=s.attempt AND w.name='postprocess.wiki')`
	done := `EXISTS(SELECT 1 FROM knowledge_processing_spans s WHERE ` + wikiSpan + ` AND s.status IN ('done','skipped')
		AND NOT EXISTS(SELECT 1 FROM task_dead_letters d WHERE ` + s.currentWikiFailureSQL() + `
		AND d.failed_at>COALESCE(s.finished_at,s.updated_at)))`
	failed := `EXISTS(SELECT 1 FROM knowledge_processing_spans s WHERE ` + wikiSpan + ` AND s.status='failed') OR
		EXISTS(SELECT 1 FROM task_dead_letters d WHERE ` + s.currentWikiFailureSQL() + `)`
	q := s.db.WithContext(ctx).Table("knowledges k").
		Joins("JOIN knowledge_bases kb ON kb.id=k.knowledge_base_id AND kb.tenant_id=k.tenant_id").
		Joins("JOIN tenants t ON t.id=k.tenant_id").
		Where("k.deleted_at IS NULL AND kb.deleted_at IS NULL AND t.deleted_at IS NULL").
		Where("k.type IN ?", documentProgressTypes)
	if f.KnowledgeBaseID != "" {
		q = q.Where("kb.id=?", f.KnowledgeBaseID)
	}
	if search := strings.ToLower(strings.TrimSpace(f.Search)); search != "" {
		pattern := "%" + escapeLikePattern(search) + "%"
		q = q.Where(
			`(LOWER(k.title) LIKE ? ESCAPE '\' OR LOWER(k.file_name) LIKE ? ESCAPE '\' `+
				`OR LOWER(kb.name) LIKE ? ESCAPE '\')`,
			pattern, pattern, pattern)
	}
	switch f.Status {
	case "unfinished":
		q = q.Where(
			"(k.parse_status IN ? OR (k.parse_status IN ? AND "+wikiEnabled+" AND ("+pending+" OR NOT "+done+")))",
			[]string{
				types.ParseStatusPending, types.ParseStatusProcessing,
				types.ParseStatusFinalizing, types.ParseStatusFailed,
			},
			[]string{types.ParseStatusCompleted, types.ParseStatusFinalizing})
	case "failed":
		q = q.Where(
			"(k.parse_status=? OR (k.parse_status IN ? AND "+wikiEnabled+
				" AND NOT "+pending+" AND NOT "+done+" AND ("+failed+")))",
			types.ParseStatusFailed,
			[]string{types.ParseStatusCompleted, types.ParseStatusFinalizing})
	case "completed":
		q = q.Where("(k.parse_status=? AND (NOT "+wikiEnabled+" OR (NOT "+pending+" AND "+done+")))",
			types.ParseStatusCompleted)
	}
	return q
}

// controlDocuments counts the control plane's matching documents and returns
// the first limit of them from offset, newest first. limit <= 0 returns none.
func (s *DocumentProgressService) controlDocuments(
	ctx context.Context, f DocumentProgressFilter, id string, offset, limit int,
) ([]progressDocumentRow, int64, error) {
	q := s.controlQuery(ctx, f)
	if id != "" {
		q = q.Where("k.id=?", id)
	}
	var total int64
	if err := q.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return nil, 0, err
	}
	if limit <= 0 || int64(offset) >= total {
		return nil, total, nil
	}
	var rows []progressDocumentRow
	if err := q.Select(controlProgressColumns).Order("k.created_at DESC,k.id DESC").
		Offset(offset).Limit(limit).Scan(&rows).Error; err != nil {
		return nil, 0, err
	}
	return rows, total, nil
}
