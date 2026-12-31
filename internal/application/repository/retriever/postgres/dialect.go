package postgres

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// bm25IndexName is the only dialect-specific constant allowed in Go (C1).
// Language and text search configuration names live entirely in PostgreSQL.
const bm25IndexName = "embeddings_search_idx"

// keywordDialectSQL reads everything the dialect decision needs in one round
// trip. The score function name is selected from a fixed list of schemas:
// ParadeDB exposes paradedb.score, some PolarDB pg_search builds pgsearch.score.
// It is detected by function rather than by extension name for that reason.
const keywordDialectSQL = `SELECT
  (SELECT n.nspname || '.score'
     FROM pg_catalog.pg_proc p
     JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname IN ('paradedb', 'pgsearch')
      AND p.proname = 'score' AND p.prokind = 'f' AND p.pronargs = 1
      AND p.proargtypes[0] = 'pg_catalog.anyelement'::regtype
      AND p.prorettype = 'pg_catalog.float4'::regtype
    ORDER BY CASE n.nspname WHEN 'paradedb' THEN 0 ELSE 1 END
    LIMIT 1) AS score_function,
  to_regprocedure('to_bm25query(text,text)') IS NOT NULL AS has_to_bm25query,
  to_regclass('` + bm25IndexName + `') IS NOT NULL AS has_bm25_index`

// keywordDialect isolates the SQL shape differences of the two BM25 dialects.
type keywordDialect interface {
	name() string
	applySelect(tx *gorm.DB, query string) *gorm.DB
	matchConds(query string) []clause.Expression
	orderBy(query string) clause.Expression
	// keepMatches drops rows that did not match any query term.
	keepMatches(rows []pgVectorWithScore) []pgVectorWithScore
}

// pgSearchDialect keeps the original ParadeDB SQL byte-for-byte.
type pgSearchDialect struct{ scoreFn string }

func (d pgSearchDialect) name() string { return "pg_search" }

func (d pgSearchDialect) applySelect(tx *gorm.DB, _ string) *gorm.DB {
	return tx.Select([]string{
		d.scoreFn + "(id) as score",
		"id",
		"content",
		"source_id",
		"source_type",
		"chunk_id",
		"knowledge_id",
		"knowledge_base_id",
		"tag_id",
	})
}

func (d pgSearchDialect) matchConds(query string) []clause.Expression {
	return []clause.Expression{clause.Expr{
		SQL:  "content ||| ?",
		Vars: []interface{}{query},
	}}
}

func (d pgSearchDialect) orderBy(string) clause.Expression {
	return clause.OrderBy{Columns: []clause.OrderByColumn{
		{Column: clause.Column{Name: "score"}, Desc: true},
	}}
}

// keepMatches is a no-op: content ||| ? already restricts rows to matches.
func (d pgSearchDialect) keepMatches(rows []pgVectorWithScore) []pgVectorWithScore {
	return rows
}

type pgTextSearchDialect struct {
	indexName string
}

func (d pgTextSearchDialect) name() string { return "pg_textsearch" }

func (d pgTextSearchDialect) applySelect(tx *gorm.DB, query string) *gorm.DB {
	// db.Select(string, args...) replaces the column list, so list every column.
	return tx.Select(
		"-(content <@> to_bm25query(?, '"+d.indexName+"')) AS score, "+
			"id, content, source_id, source_type, chunk_id, knowledge_id, knowledge_base_id, tag_id",
		query)
}

func (d pgTextSearchDialect) matchConds(string) []clause.Expression {
	// No WHERE: an ordered BM25 index scan does not return zero-score rows.
	// If the planner pre-filters through a btree index (knowledge_base_id /
	// knowledge_id) and falls back to standalone scoring, zero-score rows come
	// back after the real hits; keepMatches drops them in Go. Filtering in SQL
	// would add a third <@> and destroy the ordered scan (about 20x slower in
	// Docker measurements).
	return nil
}

// keepMatches drops the zero-score tail of a standalone-scoring plan. Rows
// are ordered best-first, so the first non-positive score ends the matches.
func (d pgTextSearchDialect) keepMatches(rows []pgVectorWithScore) []pgVectorWithScore {
	for i := range rows {
		if rows[i].Score <= 0 {
			return rows[:i]
		}
	}
	return rows
}

func (d pgTextSearchDialect) orderBy(query string) clause.Expression {
	// Must stay ASC on the un-negated expression: <@> is smaller for better
	// matches, and DESC / -(...) would lose the ordered BM25 index scan.
	return clause.OrderBy{Expression: clause.Expr{
		SQL:  "content <@> to_bm25query(?, '" + d.indexName + "')",
		Vars: []interface{}{query},
	}}
}

// probeKeywordDialect lazily detects the dialect from the actual database
// capabilities. pg_search wins when both are present. Success is cached per
// repository instance; a failed probe does not poison the cache, so transient
// catalog errors can be retried.
func (g *pgRepository) probeKeywordDialect(ctx context.Context) (keywordDialect, error) {
	g.keywordDialectMu.Lock()
	defer g.keywordDialectMu.Unlock()
	if g.keywordDialect != nil {
		return g.keywordDialect, nil
	}

	var row struct {
		ScoreFunction  *string `gorm:"column:score_function"`
		HasToBM25Query bool    `gorm:"column:has_to_bm25query"`
		HasBM25Index   bool    `gorm:"column:has_bm25_index"`
	}
	if err := g.db.WithContext(ctx).Raw(keywordDialectSQL).Scan(&row).Error; err != nil {
		return nil, fmt.Errorf("detect PostgreSQL BM25 dialect: %w", err)
	}

	var dialect keywordDialect
	switch {
	case row.ScoreFunction != nil:
		dialect = pgSearchDialect{scoreFn: *row.ScoreFunction}
	case row.HasToBM25Query && row.HasBM25Index:
		dialect = pgTextSearchDialect{indexName: bm25IndexName}
	case row.HasToBM25Query:
		return nil, errors.New("pg_textsearch is installed but the BM25 index " + bm25IndexName +
			" is missing; create public.weknora_bm25 and re-run the migration")
	default:
		return nil, errors.New("PostgreSQL keyword retrieval requires pg_search or " +
			"pg_textsearch BM25 support; check the installed extensions")
	}
	g.keywordDialect = dialect
	return dialect, nil
}

// CheckKeywordSupport runs the dialect probe once against db. Startup uses it
// so that a database missing its BM25 index (for example pg_textsearch without
// public.weknora_bm25 when the migration ran) is reported in the logs right
// away instead of on the first keyword query.
func CheckKeywordSupport(ctx context.Context, db *gorm.DB) error {
	_, err := (&pgRepository{db: db}).probeKeywordDialect(ctx)
	return err
}
