package postgres

import (
	"context"
	"regexp"
	"sync"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

func expectPGTextSearchDialect(mock sqlmock.Sqlmock, version string) {
	mock.ExpectQuery(regexp.QuoteMeta(keywordDialectSQL)).
		WillReturnRows(sqlmock.NewRows([]string{"extname", "extversion"}).AddRow("pg_textsearch", version))
	mock.ExpectQuery(regexp.QuoteMeta(toBM25QuerySQL)).
		WillReturnRows(sqlmock.NewRows([]string{"present"}).AddRow(1))
}

// The pg_textsearch shape is two <@> occurrences (SELECT + ORDER BY), no
// zero-score WHERE, and an ASC order on the un-negated expression. Adding a
// third <@> costs about 20x in the Docker measurements (see design §13.5).
func TestKeywordsRetrievePGTextSearchSQLShape(t *testing.T) {
	repo, mock := newKeywordTestRepository(t)
	expectPGTextSearchDialect(mock, "1.3.1")
	params := types.RetrieveParams{
		RetrieverType:    types.KeywordsRetrieverType,
		Query:            "云数据库 ' OR 1=1 --",
		TopK:             5,
		KnowledgeBaseIDs: []string{"kb-test"},
		KnowledgeIDs:     []string{"doc-test"},
		TagIDs:           []string{"tag-test"},
	}
	query := `SELECT -\(content <@> to_bm25query\(\$1, 'embeddings_search_idx'\)\) AS score,.*` +
		`FROM "embeddings" WHERE .*FROM chunks live .*live.deleted_at IS NULL.*"knowledge_base_id" = \$2.*` +
		`"knowledge_id" = \$3.*"tag_id" = \$4.*is_enabled IS NULL OR is_enabled = \$5.*` +
		`ORDER BY content <@> to_bm25query\(\$6, 'embeddings_search_idx'\) LIMIT \$7`
	for range 2 {
		mock.ExpectQuery(query).
			WithArgs(params.Query, "kb-test", "doc-test", "tag-test", true, params.Query, 5).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "chunk_id", "knowledge_id", "knowledge_base_id", "tag_id", "score",
			}).AddRow(1, "chunk-test", "doc-test", "kb-test", "tag-test", 4.25))
		results, err := repo.Retrieve(context.Background(), params)
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Len(t, results[0].Results, 1)
		require.Equal(t, "chunk-test", results[0].Results[0].ChunkID)
		require.Equal(t, 4.25, results[0].Results[0].Score)
	}
}

// A btree pre-filter plus standalone scoring returns non-matching rows with
// score 0 after the real hits; they must not reach fusion as keyword hits.
func TestKeywordsRetrievePGTextSearchDropsZeroScoreRows(t *testing.T) {
	repo, mock := newKeywordTestRepository(t)
	expectPGTextSearchDialect(mock, "1.7.0")
	mock.ExpectQuery(`SELECT -\(content <@> to_bm25query.*ORDER BY content <@> to_bm25query`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "chunk_id", "score"}).
			AddRow(1, "hit-1", 4.25).
			AddRow(2, "hit-2", 0.5).
			AddRow(3, "miss-1", 0.0).
			AddRow(4, "miss-2", 0.0))
	results, err := repo.KeywordsRetrieve(context.Background(), types.RetrieveParams{
		Query: "关键词测试", TopK: 4, KnowledgeIDs: []string{"doc-test"},
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Len(t, results[0].Results, 2)
	require.Equal(t, "hit-1", results[0].Results[0].ChunkID)
	require.Equal(t, "hit-2", results[0].Results[1].ChunkID)

	rows := []pgVectorWithScore{{Score: 0}}
	require.Empty(t, pgTextSearchDialect{}.keepMatches(rows))
	require.Len(t, pgSearchDialect{}.keepMatches(rows), 1, "pg_search rows are already matches")
}

func TestKeywordDialectProbeCachingAndPerRepository(t *testing.T) {
	repo, mock := newKeywordTestRepository(t)
	expectPGTextSearchDialect(mock, "1.7.0")
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			dialect, err := repo.probeKeywordDialect(context.Background())
			if err != nil || dialect.name() != "pg_textsearch" {
				t.Errorf("probe dialect = %v, %v", dialect, err)
			}
		})
	}
	wg.Wait()
	// A second repository has its own cache and talks to its own database.
	other, otherMock := newKeywordTestRepository(t)
	expectPGSearchDialect(otherMock, "paradedb.score")
	dialect, err := other.probeKeywordDialect(context.Background())
	require.NoError(t, err)
	require.Equal(t, "pg_search", dialect.name())
}

func TestKeywordDialectProbeCanceledContextCanRetry(t *testing.T) {
	repo, mock := newKeywordTestRepository(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := repo.probeKeywordDialect(ctx)
	require.ErrorIs(t, err, context.Canceled)
	expectPGTextSearchDialect(mock, "1.3.1")
	dialect, err := repo.probeKeywordDialect(context.Background())
	require.NoError(t, err)
	require.Equal(t, "pg_textsearch", dialect.name())
}

func TestBM25VersionBelow(t *testing.T) {
	for _, tc := range []struct {
		version string
		want    bool
	}{
		{"1.3.1", true},
		{"1.5.1", true},
		{"1.6.0", true},
		{"1.6.1", false},
		{"1.7.0", false},
		{"2.0", false},
		{"1.3.1-dev", false},
	} {
		require.Equal(t, tc.want, bm25VersionBelow(tc.version, "1.6.1"), tc.version)
	}
}
