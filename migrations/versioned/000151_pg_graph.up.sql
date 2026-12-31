-- Knowledge graph entities and relations for shared workspaces (control plane).
-- The twin for dedicated workspaces is migrations/dataplane/000005_pg_graph.up.sql;
-- dataplane_schema_parity_test.go asserts both chains carry the same columns.
-- pg_trgm is created by 000002_embeddings.

CREATE TABLE public.graph_nodes (
    -- id = sha256(tenant, knowledge base, knowledge, name): the entity identity
    -- is the scope, so the primary key is the only uniqueness constraint.
    id TEXT PRIMARY KEY,
    tenant_id BIGINT NOT NULL,
    knowledge_base_id TEXT NOT NULL,
    knowledge_id TEXT NOT NULL,
    name TEXT NOT NULL,
    -- JSON arrays of strings; writes merge them with a de-duplicating union.
    attributes JSONB NOT NULL DEFAULT '[]',
    chunks JSONB NOT NULL DEFAULT '[]',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Substring search on entity names; pg_trgm resolves through search_path.
CREATE INDEX graph_nodes_name_trgm ON public.graph_nodes USING gin (name gin_trgm_ops);
-- Search within a knowledge base and delete by knowledge base / document.
CREATE INDEX graph_nodes_scope ON public.graph_nodes (knowledge_base_id, knowledge_id);

CREATE TABLE public.graph_edges (
    -- id = sha256(tenant, knowledge base, knowledge, source, target, type).
    id TEXT PRIMARY KEY,
    tenant_id BIGINT NOT NULL,
    knowledge_base_id TEXT NOT NULL,
    knowledge_id TEXT NOT NULL,
    source_node_id TEXT NOT NULL,
    target_node_id TEXT NOT NULL,
    rel_type TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Node IDs already encode the knowledge base, so one-hop expansion needs only
-- the endpoint columns.
CREATE INDEX graph_edges_source ON public.graph_edges (source_node_id);
CREATE INDEX graph_edges_target ON public.graph_edges (target_node_id);
CREATE INDEX graph_edges_scope ON public.graph_edges (knowledge_base_id, knowledge_id);
