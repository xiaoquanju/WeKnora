DROP INDEX IF EXISTS public.graph_edges_scope;
DROP INDEX IF EXISTS public.graph_edges_target;
DROP INDEX IF EXISTS public.graph_edges_source;
DROP TABLE IF EXISTS public.graph_edges;

DROP INDEX IF EXISTS public.graph_nodes_scope;
DROP INDEX IF EXISTS public.graph_nodes_name_trgm;
DROP TABLE IF EXISTS public.graph_nodes;
