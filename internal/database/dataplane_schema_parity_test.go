package database

import (
	"slices"
	"testing"

	"github.com/Tencent/WeKnora/migrations"
	"github.com/stretchr/testify/require"
)

// knowledgePlaneTables is the data-plane table set from the greenfield design:
// every table whose rows live on a tenant's knowledge plane. Everything else
// (tenants, users, knowledge_bases, queue rows, spans, the Wiki ingest ledger,
// ...) stays on the control plane.
var knowledgePlaneTables = []string{
	"knowledges",
	"chunks",
	"chunk_revisions",
	"chunk_images",
	"knowledge_tags",
	"knowledge_tag_relations",
	"wiki_pages",
	"wiki_folders",
	"wiki_page_issues",
	"wiki_page_revisions",
	"wiki_page_contributions",
	"embeddings",
	"graph_nodes",
	"graph_edges",
}

// The data-plane migration group is a hand-maintained snapshot: nothing derives
// it from the control-plane chain, so a column added to a knowledge-plane table
// in `versioned/` would silently be missing on every dedicated plane and only
// surface as a runtime error against that tenant's data. This test parses both
// chains and compares their column sets.
func TestDataPlaneSnapshotMatchesControlPlaneColumns(t *testing.T) {
	control, err := parsePostgresVersionedSchema(migrations.VersionedFS, "versioned")
	require.NoError(t, err)
	dataPlane, err := parsePostgresVersionedSchema(migrations.DataPlaneFS, "dataplane")
	require.NoError(t, err)

	for _, table := range knowledgePlaneTables {
		dataPlaneColumns, ok := dataPlane.Tables[table]
		require.True(t, ok, "the data plane snapshot is missing knowledge-plane table %q", table)
		controlColumns, ok := control.Tables[table]
		require.True(t, ok, "the control-plane chain has no table %q", table)
		require.Equal(t, sortedSetKeys(controlColumns), sortedSetKeys(dataPlaneColumns),
			"columns of %q drifted between the control-plane chain and the data-plane snapshot", table)
	}

	var extra []string
	for table := range dataPlane.Tables {
		if !slices.Contains(knowledgePlaneTables, table) {
			extra = append(extra, table)
		}
	}
	require.Empty(t, extra, "the data plane snapshot carries tables outside the knowledge-plane set")
}
