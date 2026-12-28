package postgres

import (
	"context"
	"os"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TestKeywordsRetrievePGTextSearch is the pg_textsearch counterpart of
// TestKeywordsRetrieveWithQuestionGenerationOff. Opt-in: set
// WEKNORA_RETRIEVER_TEST_PGTEXTSEARCH_DSN to a disposable PG database with the
// pg_textsearch extension preloaded. The fixture lives in a transaction and is
// rolled back, matching the existing ParadeDB integration test.
func TestKeywordsRetrievePGTextSearch(t *testing.T) {
	dsn := os.Getenv("WEKNORA_RETRIEVER_TEST_PGTEXTSEARCH_DSN")
	if dsn == "" {
		t.Skip("set WEKNORA_RETRIEVER_TEST_PGTEXTSEARCH_DSN to a disposable database with pg_textsearch installed")
	}
	db, err := gorm.Open(gormpostgres.Open(dsn), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	tx := db.Begin()
	require.NoError(t, tx.Error)
	t.Cleanup(func() { require.NoError(t, tx.Rollback().Error) })
	require.NoError(t, tx.Exec(`CREATE SCHEMA keyword_bm25_test`).Error)
	// public must stay in search_path for to_bm25query and <@> to resolve.
	require.NoError(t, tx.Exec(`SET LOCAL search_path = keyword_bm25_test, public`).Error)
	require.NoError(t, tx.Exec(`SET LOCAL enable_seqscan = off`).Error)
	require.NoError(t, tx.Exec(`CREATE TEXT SEARCH CONFIGURATION weknora_bm25
		(COPY = pg_catalog.simple)`).Error)
	require.NoError(t, tx.Exec(`CREATE TABLE embeddings (
		id SERIAL PRIMARY KEY,
		source_id VARCHAR(64) NOT NULL,
		source_type INTEGER NOT NULL,
		chunk_id VARCHAR(64),
		knowledge_id VARCHAR(64),
		knowledge_base_id VARCHAR(64),
		tag_id VARCHAR(64),
		content TEXT,
		is_enabled BOOLEAN
	)`).Error)
	require.NoError(t, tx.Exec(`CREATE INDEX embeddings_search_idx ON embeddings USING bm25
		(content) WITH (text_config = 'keyword_bm25_test.weknora_bm25')`).Error)
	require.NoError(t, tx.Exec(`INSERT INTO embeddings
		(source_id, source_type, chunk_id, knowledge_base_id, content, is_enabled) VALUES
		('alpha-only', 0, 'alpha-only', 'kb-off', 'alpha alpha guide', true),
		('beta-only', 0, 'beta-only', 'kb-off', 'beta notes', true),
		('both', 0, 'both', 'kb-off', 'alpha beta alpha beta', true),
		('none', 0, 'none', 'kb-off', 'zeta completely unrelated', true)`).Error)
	require.NoError(t, tx.Exec(`CREATE TABLE chunks (id VARCHAR(64) PRIMARY KEY, deleted_at TIMESTAMPTZ)`).Error)
	require.NoError(t, tx.Exec(`INSERT INTO chunks (id) VALUES
		('alpha-only'), ('beta-only'), ('both'), ('none')`).Error)

	// Guardrail from design §13.5: the 2-occurrence shape must be an ordered
	// BM25 index scan, never an outer Sort (standalone scoring).
	var plan string
	require.NoError(t, tx.Raw(`EXPLAIN (FORMAT JSON) SELECT id FROM embeddings
		ORDER BY content <@> to_bm25query('alpha beta', 'embeddings_search_idx') LIMIT 10`).Scan(&plan).Error)
	require.Contains(t, plan, "Index Scan")
	require.NotContains(t, plan, `"Node Type": "Sort"`)

	repo := &pgRepository{db: tx}
	dialect, err := repo.probeKeywordDialect(context.Background())
	require.NoError(t, err)
	require.Equal(t, "pg_textsearch", dialect.name())

	results, err := repo.KeywordsRetrieve(context.Background(), types.RetrieveParams{
		Query: "alpha beta", TopK: 10, KnowledgeBaseIDs: []string{"kb-off"},
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.NotEmpty(t, results[0].Results)
	// OR semantics: alpha-only / beta-only / both all match; the unrelated row
	// must not be returned as a zero-score hit by an ordered index scan.
	var previous float64
	for i, hit := range results[0].Results {
		require.Positive(t, hit.Score, "zero-score row at position %d", i)
		if i > 0 {
			require.LessOrEqual(t, hit.Score, previous)
		}
		require.NotEqual(t, "none", hit.SourceID)
		previous = hit.Score
	}

	// Force the plan the planner picks for a selective btree pre-filter:
	// standalone scoring scores every candidate row, including "none" with 0.
	require.NoError(t, tx.Exec(`SET LOCAL enable_seqscan = on`).Error)
	require.NoError(t, tx.Exec(`SET LOCAL enable_indexscan = off`).Error)
	require.NoError(t, tx.Exec(`SET LOCAL enable_bitmapscan = off`).Error)
	require.NoError(t, tx.Raw(`EXPLAIN (FORMAT JSON) SELECT id FROM embeddings
		ORDER BY content <@> to_bm25query('alpha beta', 'embeddings_search_idx') LIMIT 10`).Scan(&plan).Error)
	require.Contains(t, plan, `"Node Type": "Sort"`, "expected a standalone scoring plan")
	results, err = repo.KeywordsRetrieve(context.Background(), types.RetrieveParams{
		Query: "alpha beta", TopK: 10, KnowledgeBaseIDs: []string{"kb-off"},
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Len(t, results[0].Results, 3, "only alpha-only, beta-only and both match")
	for i, hit := range results[0].Results {
		require.Positive(t, hit.Score, "zero-score row at position %d", i)
		require.NotEqual(t, "none", hit.SourceID)
	}
}
