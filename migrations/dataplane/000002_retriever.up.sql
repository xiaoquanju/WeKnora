-- Retriever migrations for a dedicated tenant PostgreSQL.
-- The dedicated PG is the default retriever for KBs that do not bind an
-- explicit vector_store_id, so extensions and indexes are always required
-- (no app.skip_embedding gate on a data plane).

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
-- pg_search only exists on ParadeDB; on pg_textsearch (e.g. TencentDB) creating
-- it fails with "extension ... is not available" and dirty recovery is disabled
-- for data planes, so the branch must be chosen before the CREATE EXTENSION.
DO $$
BEGIN
    -- An installed pg_textsearch is the DBA's choice. It must win over a pg_search
    -- package that merely exists on the server: both register the bm25 access
    -- method, so CREATE EXTENSION pg_search would fail next to it.
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_textsearch') THEN
        RAISE NOTICE '[DataPlane 000002] pg_textsearch dialect detected; skipping pg_search extension';
    ELSIF EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_search') THEN
        CREATE EXTENSION IF NOT EXISTS pg_search;
    ELSE
        RAISE WARNING '[DataPlane 000002] no BM25 extension available; BM25 index will be skipped';
    END IF;
END $$;
CREATE TABLE public.embeddings (
    id integer NOT NULL,
    created_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    source_id character varying(64) NOT NULL,
    source_type integer NOT NULL,
    chunk_id character varying(64),
    knowledge_id character varying(64),
    knowledge_base_id character varying(64),
    content text,
    dimension integer NOT NULL,
    embedding public.halfvec,
    is_enabled boolean DEFAULT true,
    tag_id character varying(36)
);

CREATE SEQUENCE public.embeddings_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.embeddings_id_seq OWNED BY public.embeddings.id;

ALTER TABLE ONLY public.embeddings ALTER COLUMN id SET DEFAULT nextval('public.embeddings_id_seq'::regclass);

ALTER TABLE ONLY public.embeddings
    ADD CONSTRAINT embeddings_pkey PRIMARY KEY (id);

CREATE INDEX embeddings_embedding_idx_1024 ON public.embeddings USING hnsw (((embedding)::public.halfvec(1024)) public.halfvec_cosine_ops) WITH (m='16', ef_construction='64') WHERE (dimension = 1024);

CREATE INDEX embeddings_embedding_idx_3584 ON public.embeddings USING hnsw (((embedding)::public.halfvec(3584)) public.halfvec_cosine_ops) WITH (m='16', ef_construction='64') WHERE (dimension = 3584);

CREATE INDEX embeddings_embedding_idx_798 ON public.embeddings USING hnsw (((embedding)::public.halfvec(798)) public.halfvec_cosine_ops) WITH (m='16', ef_construction='64') WHERE (dimension = 798);

-- golang-migrate runs this whole file as one migration, so CREATE INDEX
-- CONCURRENTLY cannot be used here. EXECUTE keeps the dialect-specific DDL
-- from being parsed on the "wrong" dialect, and pg_indexes makes it idempotent.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = 'embeddings_search_idx') THEN
        IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_search') THEN
            EXECUTE $ddl$CREATE INDEX embeddings_search_idx ON public.embeddings USING bm25 (id, knowledge_base_id, content, knowledge_id, chunk_id) WITH (key_field=id, text_fields='{
                "content": {
                  "tokenizer": {"type": "chinese_lindera"}
                }
            }')$ddl$;
        ELSIF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_textsearch')
              AND EXISTS (
                  SELECT 1 FROM pg_ts_config c
                  JOIN pg_namespace n ON n.oid = c.cfgnamespace
                  WHERE n.nspname = 'public' AND c.cfgname = 'weknora_bm25'
              ) THEN
            -- C2: frozen config name; language adaptation is pure DB-side DDL.
            EXECUTE $ddl$CREATE INDEX embeddings_search_idx ON public.embeddings USING bm25 (content) WITH (text_config='public.weknora_bm25')$ddl$;
        ELSE
            RAISE WARNING '[DataPlane 000002] BM25 index skipped: no BM25 dialect or public.weknora_bm25 missing';
        END IF;
    ELSE
        RAISE NOTICE '[DataPlane 000002] BM25 index embeddings_search_idx already exists';
    END IF;
END $$;

CREATE UNIQUE INDEX embeddings_unique_source ON public.embeddings USING btree (source_id, source_type);

CREATE INDEX idx_embeddings_chunk_id ON public.embeddings USING btree (chunk_id);

CREATE INDEX idx_embeddings_is_enabled ON public.embeddings USING btree (is_enabled);

CREATE INDEX idx_embeddings_knowledge_base_id ON public.embeddings USING btree (knowledge_base_id);

CREATE INDEX idx_embeddings_knowledge_id ON public.embeddings USING btree (knowledge_id);

CREATE INDEX idx_embeddings_tag_id ON public.embeddings USING btree (tag_id);
