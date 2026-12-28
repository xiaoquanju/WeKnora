package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/Tencent/WeKnora/internal/logger"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// bm25IndexName is the only dialect-specific constant allowed in Go (C1).
// Language and text search configuration names live entirely in PostgreSQL.
const bm25IndexName = "embeddings_search_idx"

const keywordDialectSQL = `SELECT extname, extversion FROM pg_catalog.pg_extension
WHERE extname IN ('pg_search', 'pg_textsearch')`

// A half-installed pg_textsearch makes every keyword query fail at runtime,
// so pg_extension alone is not enough to decide the dialect.
const toBM25QuerySQL = `SELECT 1 FROM pg_catalog.pg_proc
WHERE proname = 'to_bm25query' AND pronargs = 2 AND prokind = 'f'
  AND proargtypes[0] = 'pg_catalog.text'::regtype
  AND proargtypes[1] = 'pg_catalog.text'::regtype
LIMIT 1`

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
	version   string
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
// capabilities. Success is cached per repository instance; a failed probe does
// not poison the cache, so transient catalog errors can be retried.
func (g *pgRepository) probeKeywordDialect(ctx context.Context) (keywordDialect, error) {
	g.keywordScoreMu.Lock()
	defer g.keywordScoreMu.Unlock()
	if g.keywordDialect != nil {
		return g.keywordDialect, nil
	}

	var extensions []struct {
		ExtName    string `gorm:"column:extname"`
		ExtVersion string `gorm:"column:extversion"`
	}
	if err := g.db.WithContext(ctx).Raw(keywordDialectSQL).Scan(&extensions).Error; err != nil {
		return nil, fmt.Errorf("detect PostgreSQL BM25 dialect: %w", err)
	}
	versions := make(map[string]string, len(extensions))
	for _, ext := range extensions {
		versions[ext.ExtName] = ext.ExtVersion
	}

	var dialect keywordDialect
	_, hasPGSearch := versions["pg_search"]
	switch {
	case hasPGSearch:
		scoreFn, err := g.probeScoreFunction(ctx)
		if err != nil {
			return nil, err
		}
		dialect = pgSearchDialect{scoreFn: scoreFn}
	default:
		version, ok := versions["pg_textsearch"]
		if !ok {
			return nil, errors.New("PostgreSQL keyword retrieval requires pg_search or " +
				"pg_textsearch BM25 support; check the installed extensions")
		}
		var present int
		if err := g.db.WithContext(ctx).Raw(toBM25QuerySQL).Scan(&present).Error; err != nil {
			return nil, fmt.Errorf("detect pg_textsearch to_bm25query(text, text): %w", err)
		}
		if present != 1 {
			return nil, errors.New("pg_textsearch keyword retrieval requires " +
				"to_bm25query(text, text); check pg_textsearch extension compatibility")
		}
		if bm25VersionBelow(version, "1.6.1") {
			logger.GetLogger(ctx).Warnf(
				"[Postgres] pg_textsearch %s predates the 1.6.1 ordered-scan ranking fix; "+
					"verify keyword ranking before production use", version)
		}
		dialect = pgTextSearchDialect{indexName: bm25IndexName, version: version}
	}

	g.keywordDialect = dialect
	return dialect, nil
}

// bm25VersionBelow compares dotted numeric extension versions; unparsable
// versions are treated as "not below" so we never WARN on unknown formats.
func bm25VersionBelow(version, target string) bool {
	parse := func(s string) []int {
		parts := strings.Split(s, ".")
		out := make([]int, 0, len(parts))
		for _, p := range parts {
			n, err := strconv.Atoi(p)
			if err != nil {
				return nil
			}
			out = append(out, n)
		}
		return out
	}
	a, b := parse(version), parse(target)
	if a == nil || b == nil {
		return false
	}
	for i := 0; i < len(a) || i < len(b); i++ {
		var x, y int
		if i < len(a) {
			x = a[i]
		}
		if i < len(b) {
			y = b[i]
		}
		if x != y {
			return x < y
		}
	}
	return false
}
