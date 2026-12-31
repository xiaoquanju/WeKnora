// Package postgresgraph stores knowledge graph entities and relations in the
// tenant's knowledge data plane: the control-plane PostgreSQL for shared
// tenants, the dedicated PostgreSQL for isolated tenants.
package postgresgraph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
)

const (
	// Bounded fan-out for graph traversal. The public graph
	// search API applies its own smaller caps in GraphSearchService.
	graphSearchMaxSeedNodes = 200
	graphSearchMaxRows      = 2000
)

// jsonbUnion merges two JSON string arrays without duplicates: the stored
// order is kept and unseen incoming values are appended in their own order.
// Doing it inside ON CONFLICT makes concurrent writers of the same entity
// commutative, so no read-before-write or external lock is needed.
func jsonbUnion(stored, incoming string) string {
	return `(SELECT coalesce(jsonb_agg(v ORDER BY pos), '[]'::jsonb) FROM (
		SELECT v, min(pos) AS pos FROM (
			SELECT v, ord AS pos FROM jsonb_array_elements(` + stored + `) WITH ORDINALITY AS a(v, ord)
			UNION ALL
			SELECT v, jsonb_array_length(` + stored + `) + ord
				FROM jsonb_array_elements(` + incoming + `) WITH ORDINALITY AS b(v, ord)
		) u GROUP BY v) d)`
}

// One statement per table and batch. Rows are inserted in ID order so every
// writer takes row locks in the same order.
var (
	nodeUpsertSQL = `INSERT INTO graph_nodes AS g
		(id, tenant_id, knowledge_base_id, knowledge_id, name, attributes, chunks)
		SELECT t.id, ?, ?, ?, t.name, t.attributes, t.chunks
		FROM jsonb_to_recordset(?::jsonb) AS t(id text, name text, attributes jsonb, chunks jsonb)
		ORDER BY t.id
		ON CONFLICT (id) DO UPDATE SET
			attributes = ` + jsonbUnion("g.attributes", "EXCLUDED.attributes") + `,
			chunks = ` + jsonbUnion("g.chunks", "EXCLUDED.chunks") + `,
			updated_at = now()`

	edgeUpsertSQL = `INSERT INTO graph_edges
		(id, tenant_id, knowledge_base_id, knowledge_id, source_node_id, target_node_id, rel_type)
		SELECT t.id, ?, ?, ?, t.source_node_id, t.target_node_id, t.rel_type
		FROM jsonb_to_recordset(?::jsonb) AS t(id text, source_node_id text, target_node_id text, rel_type text)
		ORDER BY t.id
		ON CONFLICT (id) DO NOTHING`
)

// Repository implements both graph contracts over the routed knowledge plane.
type Repository struct {
	control *gorm.DB
	router  interfaces.DataPlaneRouter
	// enabled gates extraction and retrieval (GRAPH_BACKEND).
	enabled bool
	// hasTables is false on SQLite (Lite), which has no graph tables. Deletion
	// runs whenever the tables exist, even with the graph switched off, so a
	// document or knowledge base deleted meanwhile leaves no orphan entities.
	hasTables bool
}

var (
	_ interfaces.RetrieveGraphRepository = (*Repository)(nil)
	_ interfaces.GraphSearchRepository   = (*Repository)(nil)
)

// NewRepository builds a graph repository. control is the control-plane DB and
// router resolves the plane that owns a knowledge base.
func NewRepository(control *gorm.DB, router interfaces.DataPlaneRouter) *Repository {
	hasTables := control != nil && control.Dialector.Name() == "postgres"
	return &Repository{
		control:   control,
		router:    router,
		enabled:   hasTables && types.GraphEnabled(),
		hasTables: hasTables,
	}
}

// plane resolves the database that holds ns.KnowledgeBase's knowledge data.
// A routing error is always returned: falling back to the control plane would
// read or write an isolated tenant's graph in the wrong database.
func (r *Repository) plane(ctx context.Context, ns types.NameSpace) (*gorm.DB, uint64, error) {
	if r.router == nil {
		return r.control.WithContext(ctx), 0, nil
	}
	db, tenantID, err := r.router.ForKnowledgeBase(ctx, ns.KnowledgeBase)
	if err != nil {
		return nil, 0, fmt.Errorf("resolve graph data plane: %w", err)
	}
	if db == nil {
		return nil, 0, fmt.Errorf("graph data plane is not available")
	}
	return db.WithContext(ctx), tenantID, nil
}

type nodeRow struct {
	ID             string `gorm:"column:id"`
	Name           string `gorm:"column:name"`
	KnowledgeID    string `gorm:"column:knowledge_id"`
	AttributesJSON string `gorm:"column:attributes"`
	ChunksJSON     string `gorm:"column:chunks"`
}

type edgeRow struct {
	ID           string `gorm:"column:id"`
	SourceNodeID string `gorm:"column:source_node_id"`
	TargetNodeID string `gorm:"column:target_node_id"`
	RelType      string `gorm:"column:rel_type"`
	KnowledgeID  string `gorm:"column:knowledge_id"`
}

type nodeInput struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	Attributes []string `json:"attributes"`
	Chunks     []string `json:"chunks"`
}

type edgeInput struct {
	ID           string `json:"id"`
	SourceNodeID string `json:"source_node_id"`
	TargetNodeID string `json:"target_node_id"`
	RelType      string `json:"rel_type"`
}

// AddGraph upserts the nodes and edges of one batch (one chunk) in a single
// transaction: one statement for nodes, then one for edges.
func (r *Repository) AddGraph(ctx context.Context, ns types.NameSpace, graphs []*types.GraphData) error {
	if !r.enabled || len(graphs) == 0 {
		return nil
	}
	db, tenantID, err := r.plane(ctx, ns)
	if err != nil {
		return err
	}
	knowledgeID := ns.Knowledge
	nodes := map[string]*nodeInput{}
	edges := map[string]*edgeInput{}

	addNode := func(name string, attributes, chunks []string) string {
		if name == "" {
			return ""
		}
		id := graphNodeID(tenantID, ns.KnowledgeBase, knowledgeID, name)
		n := nodes[id]
		if n == nil {
			n = &nodeInput{ID: id, Name: name, Attributes: []string{}, Chunks: []string{}}
			nodes[id] = n
		}
		n.Attributes = mergeUnique(n.Attributes, attributes)
		n.Chunks = mergeUnique(n.Chunks, chunks)
		return id
	}

	for _, g := range graphs {
		if g == nil {
			continue
		}
		for _, n := range g.Node {
			if n != nil {
				addNode(n.Name, n.Attributes, n.Chunks)
			}
		}
	}
	for _, g := range graphs {
		if g == nil {
			continue
		}
		for _, rel := range g.Relation {
			if rel == nil || rel.Node1 == "" || rel.Node2 == "" {
				continue
			}
			// Relations may reference entities that were not emitted as nodes;
			// apoc.merge.node used to create them implicitly on the write path.
			sourceID := addNode(rel.Node1, nil, nil)
			targetID := addNode(rel.Node2, nil, nil)
			id := graphEdgeID(tenantID, ns.KnowledgeBase, knowledgeID, sourceID, targetID, rel.Type)
			edges[id] = &edgeInput{ID: id, SourceNodeID: sourceID, TargetNodeID: targetID, RelType: rel.Type}
		}
	}
	if len(nodes) == 0 {
		return nil
	}
	nodeJSON, err := json.Marshal(sortedValues(nodes))
	if err != nil {
		return fmt.Errorf("encode graph nodes: %w", err)
	}
	edgeJSON, err := json.Marshal(sortedValues(edges))
	if err != nil {
		return fmt.Errorf("encode graph edges: %w", err)
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(nodeUpsertSQL, tenantID, ns.KnowledgeBase, knowledgeID, string(nodeJSON)).Error; err != nil {
			return fmt.Errorf("upsert graph nodes: %w", err)
		}
		if len(edges) == 0 {
			return nil
		}
		if err := tx.Exec(edgeUpsertSQL, tenantID, ns.KnowledgeBase, knowledgeID, string(edgeJSON)).Error; err != nil {
			return fmt.Errorf("upsert graph edges: %w", err)
		}
		return nil
	})
}

// DelGraph removes graph data in the plane that owns each namespace. It runs
// even when the graph is switched off. Namespaces on the same plane share one
// transaction; a transaction is never opened across two planes. Nodes are
// deleted before edges, the same table order AddGraph writes in.
func (r *Repository) DelGraph(ctx context.Context, namespaces []types.NameSpace) error {
	if !r.hasTables {
		return nil
	}
	type deleteScope struct {
		filter string
		args   []any
	}
	type planeGroup struct {
		db     *gorm.DB
		scopes []deleteScope
	}
	groups := map[uint64]*planeGroup{}
	for _, ns := range namespaces {
		db, tenantID, err := r.plane(ctx, ns)
		if err != nil {
			return err
		}
		filter := "tenant_id = ? AND knowledge_base_id = ?"
		args := []any{tenantID, ns.KnowledgeBase}
		if ns.Knowledge != "" {
			filter += " AND knowledge_id = ?"
			args = append(args, ns.Knowledge)
		}
		g := groups[tenantID]
		if g == nil {
			g = &planeGroup{db: db}
			groups[tenantID] = g
		}
		g.scopes = append(g.scopes, deleteScope{filter: filter, args: args})
	}
	keys := make([]uint64, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, key := range keys {
		g := groups[key]
		if err := g.db.Transaction(func(tx *gorm.DB) error {
			for _, scope := range g.scopes {
				if err := tx.Exec("DELETE FROM graph_nodes WHERE "+scope.filter, scope.args...).Error; err != nil {
					return fmt.Errorf("delete graph nodes: %w", err)
				}
				if err := tx.Exec("DELETE FROM graph_edges WHERE "+scope.filter, scope.args...).Error; err != nil {
					return fmt.Errorf("delete graph edges: %w", err)
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// SearchNode returns a bounded one-hop neighbourhood for the entity names.
func (r *Repository) SearchNode(ctx context.Context, ns types.NameSpace, nodes []string) (*types.GraphData, error) {
	graph, reasons, err := r.search(ctx, ns, nodes, graphSearchMaxSeedNodes, graphSearchMaxRows, true)
	if err == nil && len(reasons) > 0 {
		logger.Warnf(ctx, "[GraphSearch] knowledge base %s: graph neighbourhood truncated (%s)",
			ns.KnowledgeBase, strings.Join(reasons, ", "))
	}
	return graph, err
}

// SearchGraph is the bounded candidate query behind the public graph-search API.
func (r *Repository) SearchGraph(
	ctx context.Context, ns types.NameSpace, query string,
) (*types.GraphSearchCandidates, error) {
	graph, reasons, err := r.search(ctx, ns, []string{query},
		types.GraphSearchMaxSeeds, types.GraphSearchMaxRows, false)
	if err != nil {
		return nil, err
	}
	return &types.GraphSearchCandidates{Graph: graph, TruncationReasons: reasons}, nil
}

// search implements the case-sensitive substring match, ranked seed expansion
// and one-hop edge projection shared by both graph contracts. requireEdges
// mirrors the original SearchNode Cypher: only entities with a relationship can
// seed an expansion. The public graph-search API keeps relation-less seeds so
// they can still be reported as entities.
func (r *Repository) search(
	ctx context.Context, ns types.NameSpace, terms []string, seedLimit, rowLimit int,
	requireEdges bool,
) (*types.GraphData, []string, error) {
	graph := &types.GraphData{}
	clean := make([]string, 0, len(terms))
	seenTerm := map[string]bool{}
	for _, t := range terms {
		t = strings.TrimSpace(t)
		if t == "" || seenTerm[t] {
			continue
		}
		seenTerm[t] = true
		clean = append(clean, t)
	}
	if len(clean) == 0 {
		return graph, nil, nil
	}

	if !r.enabled {
		// No graph: graph search reports "backend is not configured" (503).
		return nil, nil, nil
	}
	db, tenantID, err := r.plane(ctx, ns)
	if err != nil {
		return nil, nil, err
	}

	// pg_trgm GIN serves the LIKE candidate filter; strpos rechecks the
	// case-sensitive substring contract (pg_trgm folds case).
	likeParts, exactParts := make([]string, 0, len(clean)), make([]string, 0, len(clean))
	for range clean {
		likeParts = append(likeParts, `n.name LIKE ? ESCAPE '\'`)
	}
	for range clean {
		exactParts = append(exactParts, "strpos(n.name, ?) > 0")
	}
	seedSQL := `SELECT n.id, n.name, n.knowledge_id, n.attributes, n.chunks
		FROM graph_nodes n
		WHERE n.tenant_id = ? AND n.knowledge_base_id = ?`
	// Bind values in exactly the order the placeholders appear in seedSQL.
	args := []any{tenantID, ns.KnowledgeBase}
	if ns.Knowledge != "" {
		seedSQL += " AND n.knowledge_id = ?"
		args = append(args, ns.Knowledge)
	}
	seedSQL += ` AND (` + strings.Join(likeParts, " OR ") + `)
		AND (` + strings.Join(exactParts, " OR ") + `)`
	if requireEdges {
		seedSQL += ` AND EXISTS (SELECT 1 FROM graph_edges e
			WHERE e.tenant_id = n.tenant_id AND e.knowledge_base_id = n.knowledge_base_id
			AND (e.source_node_id = n.id OR e.target_node_id = n.id))`
	}
	// Exact matches rank first, then the shortest names. Ordering by name
	// alone lets an entity whose name is the query fall outside the cap once
	// substring matches exceed it. The +1 probe reports clipping without an
	// invented total, and has no effect on the truncation boundary itself.
	seedSQL += ` ORDER BY CASE WHEN n.name IN ? THEN 0 ELSE 1 END,
		length(n.name), n.name, n.knowledge_id, n.id
		LIMIT ?`
	for _, t := range clean {
		args = append(args, "%"+escapeLike(t)+"%")
	}
	for _, t := range clean {
		args = append(args, t)
	}
	args = append(args, clean, seedLimit+1)

	var seeds []nodeRow
	if err := db.Raw(seedSQL, args...).Scan(&seeds).Error; err != nil {
		return nil, nil, fmt.Errorf("search graph seeds: %w", err)
	}
	reasons := []string{}
	if len(seeds) > seedLimit {
		reasons = append(reasons, "candidate_seeds")
		seeds = seeds[:seedLimit]
	}
	if len(seeds) == 0 {
		return graph, reasons, nil
	}
	seedIDs := make([]string, 0, len(seeds))
	for _, row := range seeds {
		seedIDs = append(seedIDs, row.ID)
	}

	// One row per edge, attributed to its earliest seed: an edge whose other
	// endpoint is an earlier seed is dropped from the later seed's expansion.
	// Carrying seed_index into ORDER BY keeps the neighbourhoods of the
	// highest-ranked seeds when the row cap truncates the result.
	seedJSON, err := json.Marshal(seedIDs)
	if err != nil {
		return nil, nil, fmt.Errorf("encode graph seeds: %w", err)
	}
	edgeSQL := `WITH seed_order AS (
		SELECT value AS id, ordinality - 1 AS seed_index
		FROM jsonb_array_elements_text(?::jsonb) WITH ORDINALITY AS s(value, ordinality)
	)
	SELECT e.id, e.source_node_id, e.target_node_id, e.rel_type, e.knowledge_id
		FROM graph_edges e
		JOIN seed_order s ON e.source_node_id = s.id OR e.target_node_id = s.id
		WHERE e.tenant_id = ? AND e.knowledge_base_id = ?`
	edgeArgs := []any{string(seedJSON), tenantID, ns.KnowledgeBase}
	if ns.Knowledge != "" {
		edgeSQL += " AND e.knowledge_id = ?"
		edgeArgs = append(edgeArgs, ns.Knowledge)
	}
	edgeSQL += ` AND NOT (
			CASE WHEN e.source_node_id = s.id THEN e.target_node_id ELSE e.source_node_id END
		) IN (SELECT id FROM seed_order WHERE seed_index < s.seed_index)
		ORDER BY s.seed_index, e.id
		LIMIT ?`
	edgeArgs = append(edgeArgs, rowLimit+1)

	var edges []edgeRow
	if err := db.Raw(edgeSQL, edgeArgs...).Scan(&edges).Error; err != nil {
		return nil, nil, fmt.Errorf("search graph edges: %w", err)
	}
	if len(edges) > rowLimit {
		reasons = append(reasons, "candidate_relations")
		edges = edges[:rowLimit]
	}

	ids := append([]string{}, seedIDs...)
	for _, e := range edges {
		ids = append(ids, e.SourceNodeID, e.TargetNodeID)
	}
	ids = uniqueStrings(ids)
	nodeSQL := `SELECT id, name, knowledge_id, attributes, chunks
		FROM graph_nodes
		WHERE tenant_id = ? AND knowledge_base_id = ?`
	nodeArgs := []any{tenantID, ns.KnowledgeBase}
	if ns.Knowledge != "" {
		nodeSQL += " AND knowledge_id = ?"
		nodeArgs = append(nodeArgs, ns.Knowledge)
	}
	nodeSQL += " AND id IN ?"
	nodeArgs = append(nodeArgs, ids)
	var rows []nodeRow
	if err := db.Raw(nodeSQL, nodeArgs...).Scan(&rows).Error; err != nil {
		return nil, nil, fmt.Errorf("load graph nodes: %w", err)
	}
	// Seeds first (highest-ranked evidence first), then edge endpoints in row
	// order, matching the projection order of the original Cypher queries.
	byID := make(map[string]*nodeRow, len(rows))
	for i := range rows {
		byID[rows[i].ID] = &rows[i]
	}
	names := map[string]string{}
	emit := func(id string) {
		row := byID[id]
		if row == nil {
			return
		}
		if _, ok := names[id]; ok {
			return
		}
		names[id] = row.Name
		graph.Node = append(graph.Node, &types.GraphNode{
			ID: row.ID, Name: row.Name, KnowledgeID: row.KnowledgeID,
			Attributes: decodeStrings(row.AttributesJSON), Chunks: decodeStrings(row.ChunksJSON),
		})
	}
	for _, id := range seedIDs {
		emit(id)
	}
	for _, e := range edges {
		emit(e.SourceNodeID)
		emit(e.TargetNodeID)
	}
	for _, e := range edges {
		// Both endpoints must have survived the namespace projection.
		if names[e.SourceNodeID] == "" || names[e.TargetNodeID] == "" {
			continue
		}
		graph.Relation = append(graph.Relation, &types.GraphRelation{
			ID: e.ID, SourceID: e.SourceNodeID, TargetID: e.TargetNodeID,
			Type: e.RelType, Node1: names[e.SourceNodeID], Node2: names[e.TargetNodeID],
		})
	}
	return graph, reasons, nil
}

func graphNodeID(tenantID uint64, kbID, knowledgeID, name string) string {
	return hashID("entity", strconv.FormatUint(tenantID, 10), kbID, knowledgeID, name)
}

func graphEdgeID(tenantID uint64, kbID, knowledgeID, sourceID, targetID, relType string) string {
	return hashID("relation", strconv.FormatUint(tenantID, 10), kbID, knowledgeID, sourceID, targetID, relType)
}

// hashID produces a deterministic identity so graph reindexing never changes
// the IDs exposed by the public graph-search API.
func hashID(parts ...string) string {
	data, _ := json.Marshal(parts)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func mergeUnique(a, b []string) []string {
	return uniqueStrings(append(append([]string{}, a...), b...))
}

func uniqueStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

func decodeStrings(raw string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil
	}
	return out
}

// sortedValues returns the map values ordered by key (the row ID).
func sortedValues[T any](m map[string]*T) []*T {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*T, 0, len(keys))
	for _, k := range keys {
		out = append(out, m[k])
	}
	return out
}

// escapeLike makes a search term match literally inside LIKE ... ESCAPE '\'.
var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

func escapeLike(s string) string { return likeEscaper.Replace(s) }
