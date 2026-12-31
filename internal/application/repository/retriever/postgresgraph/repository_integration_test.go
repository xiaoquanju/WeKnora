package postgresgraph

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// fakeRouter embeds the interface so only the routing method actually used by
// the repository has to be implemented.
type fakeRouter struct {
	interfaces.DataPlaneRouter
	db *gorm.DB
}

func (r fakeRouter) ForKnowledgeBase(context.Context, string) (*gorm.DB, uint64, error) {
	return r.db, 10000, nil
}

type graphPlane struct {
	db       *gorm.DB
	tenantID uint64
}

// planeRouter splits knowledge bases between two real PostgreSQL databases.
type planeRouter struct {
	interfaces.DataPlaneRouter
	planes map[string]graphPlane
}

func (r planeRouter) ForKnowledgeBase(_ context.Context, kb string) (*gorm.DB, uint64, error) {
	p, ok := r.planes[kb]
	if !ok {
		return nil, 0, fmt.Errorf("unknown knowledge base %q", kb)
	}
	return p.db, p.tenantID, nil
}

func countRows(t *testing.T, db *gorm.DB, table string) int64 {
	t.Helper()
	var n int64
	if err := db.Table(table).Count(&n).Error; err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func openE2EDB(t *testing.T, url string) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(postgres.Open(url), &gorm.Config{})
	if err != nil {
		t.Fatalf("open %s: %v", url, err)
	}
	return db
}

// TestGraphRepositoryAcrossDataPlanes exercises the real PostgreSQL DDL from
// versioned/000151 and dataplane/000005 against a shared control plane and a
// dedicated tenant plane.
//
// Run with:
//
//	WEKNORA_GRAPH_TEST_PG_URL=postgres://postgres:pass@127.0.0.1:5432/weknora?sslmode=disable \
//	WEKNORA_GRAPH_TEST_DEDICATED_PG_URL=postgres://postgres:pass@127.0.0.1:5432/weknora_dedicated?sslmode=disable \
//	go test ./internal/application/repository/retriever/postgresgraph/ \
//		-run TestGraphRepositoryAcrossDataPlanes -count=1
func TestGraphRepositoryAcrossDataPlanes(t *testing.T) {
	controlURL := os.Getenv("WEKNORA_GRAPH_TEST_PG_URL")
	dedicatedURL := os.Getenv("WEKNORA_GRAPH_TEST_DEDICATED_PG_URL")
	if controlURL == "" || dedicatedURL == "" {
		t.Skip("set WEKNORA_GRAPH_TEST_PG_URL and WEKNORA_GRAPH_TEST_DEDICATED_PG_URL")
	}
	t.Setenv("GRAPH_BACKEND", "postgres")

	ctx := context.Background()
	control := openE2EDB(t, controlURL)
	dedicated := openE2EDB(t, dedicatedURL)
	for _, db := range []*gorm.DB{control, dedicated} {
		for _, stmt := range []string{"DELETE FROM graph_edges", "DELETE FROM graph_nodes"} {
			if err := db.Exec(stmt).Error; err != nil {
				t.Fatalf("clean graph tables: %v", err)
			}
		}
	}

	shared := NewRepository(control, nil)
	isolated := NewRepository(control, fakeRouter{db: dedicated})
	ns := types.NameSpace{KnowledgeBase: "kb-e2e", Knowledge: "doc-e2e"}

	write := func(repo *Repository, chunks []string) {
		t.Helper()
		err := repo.AddGraph(ctx, ns, []*types.GraphData{{
			Node: []*types.GraphNode{
				{Name: "Alice", Chunks: chunks, Attributes: []string{"person"}},
				{Name: "Acme", Chunks: chunks, Attributes: []string{"org"}},
			},
			Relation: []*types.GraphRelation{
				{Node1: "Alice", Node2: "Acme", Type: "WORKS_AT"},
			},
		}})
		if err != nil {
			t.Fatalf("AddGraph: %v", err)
		}
	}

	write(shared, []string{"chunk-1"})

	graph, err := shared.SearchNode(ctx, ns, []string{"Alice"})
	if err != nil {
		t.Fatalf("SearchNode: %v", err)
	}
	if graph == nil || len(graph.Node) != 2 || len(graph.Relation) != 1 {
		t.Fatalf("unexpected one-hop graph: %+v", graph)
	}
	var aliceChunks []string
	for _, n := range graph.Node {
		if n.Name == "Alice" {
			aliceChunks = n.Chunks
		}
	}
	if len(aliceChunks) != 1 || aliceChunks[0] != "chunk-1" {
		t.Fatalf("unexpected chunks: %v", aliceChunks)
	}

	candidates, err := shared.SearchGraph(ctx, ns, "Ali")
	if err != nil {
		t.Fatalf("SearchGraph: %v", err)
	}
	if candidates.Graph == nil || len(candidates.Graph.Node) == 0 {
		t.Fatal("case-sensitive substring should match 'Alice'")
	}
	if candidates.Graph.Node[0].KnowledgeID != "doc-e2e" {
		t.Fatalf("unexpected knowledge id: %q", candidates.Graph.Node[0].KnowledgeID)
	}
	if c, _ := shared.SearchGraph(ctx, ns, "alice"); c.Graph == nil || len(c.Graph.Node) != 0 {
		t.Fatal("graph substring match must be case-sensitive")
	}

	// The dedicated plane must not see shared-plane rows.
	if c, err := isolated.SearchGraph(ctx, ns, "Ali"); err != nil {
		t.Fatalf("isolated SearchGraph: %v", err)
	} else if c.Graph == nil || len(c.Graph.Node) != 0 {
		t.Fatal("dedicated plane leaked control-plane graph data")
	}

	write(isolated, []string{"dedicated-chunk"})
	if c, err := isolated.SearchGraph(ctx, ns, "Ali"); err != nil {
		t.Fatalf("isolated SearchGraph after write: %v", err)
	} else if c.Graph == nil || len(c.Graph.Node) != 2 {
		t.Fatalf("dedicated write not visible: %+v", c.Graph)
	}
	if c, _ := shared.SearchGraph(ctx, ns, "Ali"); c.Graph == nil || len(c.Graph.Node) != 2 {
		t.Fatal("shared plane changed after dedicated write")
	}

	// Upsert merges chunk unions instead of overwriting them.
	write(isolated, []string{"dedicated-chunk-2"})
	c, err := isolated.SearchGraph(ctx, ns, "Alice")
	if err != nil {
		t.Fatalf("SearchGraph after upsert: %v", err)
	}
	for _, n := range c.Graph.Node {
		if n.Name == "Alice" && len(n.Chunks) != 2 {
			t.Fatalf("chunk union not merged: %v", n.Chunks)
		}
	}

	if err := isolated.DelGraph(ctx, []types.NameSpace{ns}); err != nil {
		t.Fatalf("DelGraph: %v", err)
	}
	if c, _ := isolated.SearchGraph(ctx, ns, "Ali"); c.Graph == nil || len(c.Graph.Node) != 0 {
		t.Fatal("DelGraph did not clean the dedicated plane")
	}
	if c, _ := shared.SearchGraph(ctx, ns, "Ali"); c.Graph == nil || len(c.Graph.Node) != 2 {
		t.Fatal("DelGraph on dedicated plane affected control plane")
	}

	t.Setenv("GRAPH_BACKEND", "none")
	disabled := NewRepository(control, nil)
	if err := disabled.AddGraph(ctx, ns, []*types.GraphData{{Node: []*types.GraphNode{{Name: "Ghost"}}}}); err != nil {
		t.Fatalf("disabled AddGraph: %v", err)
	}
	if c, err := disabled.SearchGraph(ctx, ns, "Ghost"); err != nil || c.Graph != nil {
		t.Fatalf("disabled backend must be a no-op / unconfigured: %+v, %v", c, err)
	}
	// Deletion still runs with the graph switched off, so a document deleted
	// meanwhile cannot resurface once the graph is switched back on.
	if err := disabled.DelGraph(ctx, []types.NameSpace{ns}); err != nil {
		t.Fatalf("disabled DelGraph: %v", err)
	}
	if got := countRows(t, control, "graph_nodes"); got != 0 {
		t.Fatalf("disabled DelGraph left %d nodes", got)
	}
}

// Concurrent writers of the same entity (two chunks of one document) must
// both land in the chunk union: the merge happens inside ON CONFLICT, not in a
// read-modify-write in Go.
func TestAddGraphConcurrentChunkUnion(t *testing.T) {
	repo, control := cleanControlPlane(t)
	ctx := context.Background()
	ns := types.NameSpace{KnowledgeBase: "kb-union", Knowledge: "doc-union"}
	const writers = 16
	errs := make(chan error, writers)
	for i := range writers {
		go func() {
			chunk := fmt.Sprintf("chunk-%02d", i)
			errs <- repo.AddGraph(ctx, ns, []*types.GraphData{{
				Node: []*types.GraphNode{
					{Name: "Alice", Chunks: []string{chunk}, Attributes: []string{"person"}},
					{Name: "Acme", Chunks: []string{chunk}},
				},
				Relation: []*types.GraphRelation{{Node1: "Alice", Node2: "Acme", Type: "WORKS_AT"}},
			}})
		}()
	}
	for range writers {
		if err := <-errs; err != nil {
			t.Fatalf("AddGraph: %v", err)
		}
	}
	var row struct {
		Chunks     int `gorm:"column:chunks"`
		Attributes int `gorm:"column:attributes"`
	}
	if err := control.Raw(`SELECT jsonb_array_length(chunks) AS chunks, jsonb_array_length(attributes) AS attributes
		FROM graph_nodes WHERE name = 'Alice'`).Scan(&row).Error; err != nil {
		t.Fatalf("read Alice: %v", err)
	}
	if row.Chunks != writers || row.Attributes != 1 {
		t.Fatalf("union lost values: chunks=%d attributes=%d", row.Chunks, row.Attributes)
	}
	if got := countRows(t, control, "graph_edges"); got != 1 {
		t.Fatalf("got %d edges, want 1", got)
	}
}

// LIKE metacharacters in a search term match literally.
func TestGraphSearchEscapesLikePattern(t *testing.T) {
	repo, _ := cleanControlPlane(t)
	ctx := context.Background()
	ns := types.NameSpace{KnowledgeBase: "kb-like", Knowledge: "doc-like"}
	if err := repo.AddGraph(ctx, ns, []*types.GraphData{{
		Node: []*types.GraphNode{{Name: `C:\path`}, {Name: "100%"}, {Name: "1000"}, {Name: "a_b"}, {Name: "axb"}},
	}}); err != nil {
		t.Fatalf("AddGraph: %v", err)
	}
	for term, want := range map[string][]string{
		`C:\p`: {`C:\path`},
		"0%":   {"100%"},
		"a_":   {"a_b"},
	} {
		c, err := repo.SearchGraph(ctx, ns, term)
		if err != nil {
			t.Fatalf("SearchGraph %q: %v", term, err)
		}
		names := graphNames(c.Graph)
		if len(names) != len(want) {
			t.Fatalf("SearchGraph %q = %v, want %v", term, names, want)
		}
		for _, w := range want {
			if !names[w] {
				t.Fatalf("SearchGraph %q = %v, want %v", term, names, want)
			}
		}
	}
}

// TestDelGraphGroupsNamespacesByPlane checks that namespaces sharing a tenant
// plane are deleted together and that no transaction spans two databases.
func TestDelGraphGroupsNamespacesByPlane(t *testing.T) {
	controlURL := os.Getenv("WEKNORA_GRAPH_TEST_PG_URL")
	dedicatedURL := os.Getenv("WEKNORA_GRAPH_TEST_DEDICATED_PG_URL")
	if controlURL == "" || dedicatedURL == "" {
		t.Skip("set WEKNORA_GRAPH_TEST_PG_URL and WEKNORA_GRAPH_TEST_DEDICATED_PG_URL")
	}
	t.Setenv("GRAPH_BACKEND", "postgres")

	ctx := context.Background()
	control := openE2EDB(t, controlURL)
	dedicated := openE2EDB(t, dedicatedURL)
	for _, db := range []*gorm.DB{control, dedicated} {
		for _, stmt := range []string{"DELETE FROM graph_edges", "DELETE FROM graph_nodes"} {
			if err := db.Exec(stmt).Error; err != nil {
				t.Fatalf("clean graph tables: %v", err)
			}
		}
	}

	router := planeRouter{planes: map[string]graphPlane{
		"kb-shared-a":    {db: control, tenantID: 20000},
		"kb-shared-b":    {db: control, tenantID: 20000},
		"kb-dedicated-a": {db: dedicated, tenantID: 10000},
		"kb-dedicated-b": {db: dedicated, tenantID: 10000},
		"kb-keep":        {db: dedicated, tenantID: 10000},
	}}
	repo := NewRepository(control, router)
	targets := []types.NameSpace{
		{KnowledgeBase: "kb-shared-a", Knowledge: "doc-1"},
		{KnowledgeBase: "kb-shared-b", Knowledge: "doc-1"},
		{KnowledgeBase: "kb-dedicated-a", Knowledge: "doc-1"},
		{KnowledgeBase: "kb-dedicated-b", Knowledge: "doc-1"},
	}
	keep := types.NameSpace{KnowledgeBase: "kb-keep", Knowledge: "doc-1"}

	for _, ns := range targets {
		if err := repo.AddGraph(ctx, ns, []*types.GraphData{{
			Node: []*types.GraphNode{
				{Name: "N-" + ns.KnowledgeBase, Chunks: []string{"chunk-1"}},
				{Name: "M-" + ns.KnowledgeBase, Chunks: []string{"chunk-1"}},
			},
			Relation: []*types.GraphRelation{
				{Node1: "N-" + ns.KnowledgeBase, Node2: "M-" + ns.KnowledgeBase, Type: "LINK"},
			},
		}}); err != nil {
			t.Fatalf("AddGraph %s: %v", ns.KnowledgeBase, err)
		}
	}
	if err := repo.AddGraph(ctx, keep, []*types.GraphData{{
		Node: []*types.GraphNode{{Name: "N-kb-keep", Chunks: []string{"chunk-keep"}}},
	}}); err != nil {
		t.Fatalf("AddGraph keep: %v", err)
	}

	if err := repo.DelGraph(ctx, targets); err != nil {
		t.Fatalf("DelGraph across planes: %v", err)
	}
	for _, tc := range []struct {
		name      string
		db        *gorm.DB
		wantNodes int64
	}{
		{name: "control", db: control, wantNodes: 0},
		{name: "dedicated", db: dedicated, wantNodes: 1},
	} {
		if got := countRows(t, tc.db, "graph_nodes"); got != tc.wantNodes {
			t.Fatalf("%s plane: got %d graph_nodes, want %d", tc.name, got, tc.wantNodes)
		}
		if got := countRows(t, tc.db, "graph_edges"); got != 0 {
			t.Fatalf("%s plane: got %d graph_edges, want 0", tc.name, got)
		}
	}
	// graph-search only expands seed nodes that have an edge, and the kept
	// namespace has none, so verify the surviving row directly.
	var surviving []struct {
		Name            string `gorm:"column:name"`
		KnowledgeBaseID string `gorm:"column:knowledge_base_id"`
		KnowledgeID     string `gorm:"column:knowledge_id"`
	}
	if err := dedicated.Raw("SELECT name, knowledge_base_id, knowledge_id FROM graph_nodes WHERE tenant_id = ?", 10000).
		Scan(&surviving).Error; err != nil {
		t.Fatalf("query surviving nodes: %v", err)
	}
	if len(surviving) != 1 || surviving[0].Name != "N-kb-keep" ||
		surviving[0].KnowledgeBaseID != keep.KnowledgeBase || surviving[0].KnowledgeID != keep.Knowledge {
		t.Fatalf("DelGraph removed an unrelated namespace: %+v", surviving)
	}
}

func graphNames(g *types.GraphData) map[string]bool {
	out := map[string]bool{}
	if g == nil {
		return out
	}
	for _, n := range g.Node {
		if n != nil {
			out[n.Name] = true
		}
	}
	return out
}

func hasReason(reasons []string, want string) bool {
	for _, r := range reasons {
		if r == want {
			return true
		}
	}
	return false
}

func cleanControlPlane(t *testing.T) (*Repository, *gorm.DB) {
	t.Helper()
	controlURL := os.Getenv("WEKNORA_GRAPH_TEST_PG_URL")
	if controlURL == "" {
		t.Skip("set WEKNORA_GRAPH_TEST_PG_URL")
	}
	t.Setenv("GRAPH_BACKEND", "postgres")
	control := openE2EDB(t, controlURL)
	for _, stmt := range []string{"DELETE FROM graph_edges", "DELETE FROM graph_nodes"} {
		if err := control.Exec(stmt).Error; err != nil {
			t.Fatalf("clean graph tables: %v", err)
		}
	}
	return NewRepository(control, nil), control
}

// TestGraphSearchParity pins the observable behaviour of the former Neo4j
// adapters: the public API keeps relation-less seeds, exact names rank first,
// an edge is expanded only from its earliest seed, and a document namespace
// never exposes another document's graph.
func TestGraphSearchParity(t *testing.T) {
	repo, control := cleanControlPlane(t)
	ctx := context.Background()
	ns := types.NameSpace{KnowledgeBase: "kb-parity", Knowledge: "doc-a"}
	otherDoc := types.NameSpace{KnowledgeBase: "kb-parity", Knowledge: "doc-b"}
	wholeKB := types.NameSpace{KnowledgeBase: "kb-parity"}
	write := func(n types.NameSpace, names []string, rels []*types.GraphRelation) {
		t.Helper()
		nodes := make([]*types.GraphNode, 0, len(names))
		for _, name := range names {
			nodes = append(nodes, &types.GraphNode{Name: name, Chunks: []string{"chunk-" + name}})
		}
		if err := repo.AddGraph(ctx, n, []*types.GraphData{{Node: nodes, Relation: rels}}); err != nil {
			t.Fatalf("AddGraph: %v", err)
		}
	}

	write(ns, []string{"Ali", "Alice", "Acme"},
		[]*types.GraphRelation{{Node1: "Alice", Node2: "Acme", Type: "WORKS_AT"}})

	// "Ali" has no relation: the public API still reports it, SearchNode does not.
	c, err := repo.SearchGraph(ctx, ns, "Ali")
	if err != nil {
		t.Fatalf("SearchGraph: %v", err)
	}
	if names := graphNames(c.Graph); !names["Ali"] || !names["Alice"] || !names["Acme"] {
		t.Fatalf("relation-less seed or one-hop neighbour missing: %v", names)
	}
	if c.Graph.Node[0].Name != "Ali" {
		t.Fatalf("exact match must rank first, got %q", c.Graph.Node[0].Name)
	}
	if len(c.Graph.Relation) != 1 || c.Graph.Relation[0].Node1 != "Alice" ||
		c.Graph.Relation[0].Node2 != "Acme" {
		t.Fatalf("unexpected relations: %+v", c.Graph.Relation)
	}
	g, err := repo.SearchNode(ctx, ns, []string{"Ali"})
	if err != nil {
		t.Fatalf("SearchNode: %v", err)
	}
	if names := graphNames(g); names["Ali"] || !names["Alice"] || !names["Acme"] {
		t.Fatalf("SearchNode must require an edge on seeds: %v", names)
	}
	if len(g.Relation) != 1 {
		t.Fatalf("SearchNode returned %d relations, want 1", len(g.Relation))
	}

	// Exact matches of any term rank ahead of substring-only matches, even
	// when the exact name is longer. Without the rank, "LongName" would come
	// after "AB"/"XA" when ordered by length alone.
	rankNS := types.NameSpace{KnowledgeBase: "kb-rank", Knowledge: "doc-rank"}
	write(rankNS, []string{"A", "AB", "LongName", "XA", "XB", "XL"}, []*types.GraphRelation{
		{Node1: "A", Node2: "XA", Type: "T"},
		{Node1: "AB", Node2: "XB", Type: "T"},
		{Node1: "LongName", Node2: "XL", Type: "T"},
	})
	g, err = repo.SearchNode(ctx, rankNS, []string{"LongName", "A"})
	if err != nil {
		t.Fatalf("SearchNode ranked: %v", err)
	}
	if len(g.Node) < 2 || g.Node[0].Name != "A" || g.Node[1].Name != "LongName" {
		t.Fatalf("exact-name ranking lost: %+v", g.Node)
	}
	if len(g.Relation) != 3 {
		t.Fatalf("each edge must expand from its earliest seed only, got %d relations", len(g.Relation))
	}

	// A document namespace must not reach into another document's graph.
	write(otherDoc, []string{"AliceB", "AcmeB"},
		[]*types.GraphRelation{{Node1: "AliceB", Node2: "AcmeB", Type: "WORKS_AT"}})
	c, err = repo.SearchGraph(ctx, ns, "Ali")
	if err != nil {
		t.Fatalf("scoped SearchGraph: %v", err)
	}
	if names := graphNames(c.Graph); names["AliceB"] || names["AcmeB"] {
		t.Fatalf("document scope leaked another document's graph: %v", names)
	}
	c, err = repo.SearchGraph(ctx, wholeKB, "AliceB")
	if err != nil {
		t.Fatalf("whole-KB SearchGraph: %v", err)
	}
	if names := graphNames(c.Graph); !names["AliceB"] || !names["AcmeB"] {
		t.Fatalf("whole-KB namespace must see both documents: %v", names)
	}

	// Defensive check on the edge/node scope filter: an out-of-document edge
	// whose source happens to be a doc-a node must not be projected.
	aliceID := graphNodeID(0, ns.KnowledgeBase, ns.Knowledge, "Alice")
	if err := control.Exec(`INSERT INTO graph_edges
		(id, tenant_id, knowledge_base_id, knowledge_id, source_node_id, target_node_id, rel_type)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"cross-doc-edge", 0, ns.KnowledgeBase, otherDoc.Knowledge, aliceID, "missing-node", "CROSS").Error; err != nil {
		t.Fatalf("insert out-of-scope edge: %v", err)
	}
	c, err = repo.SearchGraph(ctx, ns, "Alice")
	if err != nil {
		t.Fatalf("scoped SearchGraph after out-of-scope edge: %v", err)
	}
	for _, rel := range c.Graph.Relation {
		if rel.ID == "cross-doc-edge" {
			t.Fatal("document namespace projected an out-of-document edge")
		}
	}
}

// TestGraphSearchTruncationReasons checks the probe-based cap metadata that
// the public API exposes in truncation_reasons.
func TestGraphSearchTruncationReasons(t *testing.T) {
	repo, _ := cleanControlPlane(t)
	ctx := context.Background()
	ns := types.NameSpace{KnowledgeBase: "kb-bulk", Knowledge: "doc-bulk"}
	nodes := []*types.GraphNode{}
	rels := []*types.GraphRelation{}
	for i := 0; i < 100; i++ {
		seed := fmt.Sprintf("Bulk%03d", i)
		nodes = append(nodes, &types.GraphNode{Name: seed, Chunks: []string{"chunk-" + seed}})
		for j := 0; j < 6; j++ {
			hub := fmt.Sprintf("Hub%03d_%d", i, j)
			nodes = append(nodes, &types.GraphNode{Name: hub, Chunks: []string{"chunk-" + hub}})
			rels = append(rels, &types.GraphRelation{Node1: seed, Node2: hub, Type: "LINK"})
		}
	}
	if err := repo.AddGraph(ctx, ns, []*types.GraphData{{Node: nodes, Relation: rels}}); err != nil {
		t.Fatalf("AddGraph bulk: %v", err)
	}

	// Exactly GraphSearchMaxSeeds matches must not be reported as clipped;
	// 600 stored edges exceed GraphSearchMaxRows.
	c, err := repo.SearchGraph(ctx, ns, "Bulk")
	if err != nil {
		t.Fatalf("SearchGraph bulk: %v", err)
	}
	if hasReason(c.TruncationReasons, "candidate_seeds") ||
		!hasReason(c.TruncationReasons, "candidate_relations") {
		t.Fatalf("unexpected truncation reasons: %v", c.TruncationReasons)
	}
	if len(c.Graph.Relation) != types.GraphSearchMaxRows {
		t.Fatalf("got %d relations, want %d", len(c.Graph.Relation), types.GraphSearchMaxRows)
	}

	if err := repo.AddGraph(ctx, ns, []*types.GraphData{{
		Node: []*types.GraphNode{
			{Name: "Bulk100", Chunks: []string{"chunk-Bulk100"}},
			{Name: "Hub100_0", Chunks: []string{"chunk-Hub100_0"}},
		},
		Relation: []*types.GraphRelation{{Node1: "Bulk100", Node2: "Hub100_0", Type: "LINK"}},
	}}); err != nil {
		t.Fatalf("AddGraph extra seed: %v", err)
	}
	c, err = repo.SearchGraph(ctx, ns, "Bulk")
	if err != nil {
		t.Fatalf("SearchGraph after extra seed: %v", err)
	}
	if !hasReason(c.TruncationReasons, "candidate_seeds") ||
		!hasReason(c.TruncationReasons, "candidate_relations") {
		t.Fatalf("probe did not report both caps: %v", c.TruncationReasons)
	}
	if len(c.Graph.Node) < types.GraphSearchMaxSeeds {
		t.Fatalf("seed cap truncated too early: %d nodes", len(c.Graph.Node))
	}
}
