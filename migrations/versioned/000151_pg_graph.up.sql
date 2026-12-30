-- Knowledge graph entities/relations for shared tenants (control plane).
-- The twin migration for isolated tenants is migrations/dataplane/000005_pg_graph.up.sql;
-- dataplane_schema_parity_test.go asserts both chains carry the same columns.
-- Arrays are stored as JSON text so the same DDL works on the control plane
-- and on a dedicated PostgreSQL without additional extensions (pg_trgm is
-- already created by 000002_embeddings).

CREATE TABLE public.graph_nodes (
    id TEXT NOT NULL,
    tenant_id BIGINT NOT NULL,
    knowledge_base_id TEXT NOT NULL,
    knowledge_id TEXT NOT NULL,
    name TEXT NOT NULL,
    attributes_json TEXT NOT NULL DEFAULT '[]',
    chunks_json TEXT NOT NULL DEFAULT '[]',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id),
    CONSTRAINT graph_nodes_scope_key UNIQUE (tenant_id, knowledge_base_id, knowledge_id, name)
);

CREATE INDEX graph_nodes_name_trgm ON public.graph_nodes USING gin (name public.gin_trgm_ops);
CREATE INDEX graph_nodes_scope ON public.graph_nodes (tenant_id, knowledge_base_id, knowledge_id);

CREATE TABLE public.graph_edges (
    id TEXT NOT NULL,
    tenant_id BIGINT NOT NULL,
    knowledge_base_id TEXT NOT NULL,
    knowledge_id TEXT NOT NULL,
    source_node_id TEXT NOT NULL,
    target_node_id TEXT NOT NULL,
    rel_type TEXT NOT NULL,
    attributes_json TEXT NOT NULL DEFAULT '[]',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id),
    CONSTRAINT graph_edges_scope_key UNIQUE (tenant_id, knowledge_base_id, knowledge_id, source_node_id, target_node_id, rel_type)
);

CREATE INDEX graph_edges_source ON public.graph_edges (tenant_id, knowledge_base_id, source_node_id);
CREATE INDEX graph_edges_target ON public.graph_edges (tenant_id, knowledge_base_id, target_node_id);
CREATE INDEX graph_edges_scope ON public.graph_edges (tenant_id, knowledge_base_id, knowledge_id);
