-- Knowledge plane migrations for a dedicated tenant PostgreSQL (greenfield).
-- This is the final-state schema of the knowledge data tables, derived from the
-- control-plane migrations. No control-plane tables (tenants, users,
-- knowledge_bases, permissions, ...) are created here.
--
-- Group: knowledge plane. Applied via database.RunDataPlaneMigrations, which
-- refuses a target that already holds control-plane tables: both chains use
-- golang-migrate's default schema_migrations table, so their version numbers
-- would collide on a control-plane database.

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- GORM-assigned monotonic IDs used by chunks.seq_id and knowledge_tags.seq_id.
-- pg_dump -t <table> does not emit sequences, so they are declared here.
CREATE SEQUENCE IF NOT EXISTS public.chunks_seq_id_seq AS bigint START WITH 100000000 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1;
CREATE SEQUENCE IF NOT EXISTS public.knowledge_tags_seq_id_seq AS bigint START WITH 10000000 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1;
CREATE TABLE public.chunk_images (
    chunk_id character varying(36) NOT NULL,
    image_index integer NOT NULL,
    tenant_id bigint NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    knowledge_id character varying(36) NOT NULL,
    chunk_type character varying(20) DEFAULT ''::character varying NOT NULL,
    image_key text NOT NULL,
    url text DEFAULT ''::text NOT NULL,
    original_url text DEFAULT ''::text NOT NULL,
    caption text DEFAULT ''::text NOT NULL,
    ocr_text text DEFAULT ''::text NOT NULL,
    attrs jsonb DEFAULT '{}'::jsonb NOT NULL,
    is_enabled boolean DEFAULT true NOT NULL,
    status integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone,
    updated_at timestamp with time zone
);

CREATE TABLE public.chunk_revisions (
    id character varying(36) NOT NULL,
    tenant_id bigint NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    knowledge_id character varying(36) NOT NULL,
    chunk_id character varying(36) NOT NULL,
    revision integer NOT NULL,
    content text DEFAULT ''::text NOT NULL,
    is_enabled boolean DEFAULT true NOT NULL,
    editor_id character varying(64) DEFAULT ''::character varying NOT NULL,
    edit_source character varying(16) DEFAULT 'user'::character varying NOT NULL,
    edited_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.chunks (
    id character varying(36) DEFAULT public.uuid_generate_v4() NOT NULL,
    tenant_id bigint NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    knowledge_id character varying(36) NOT NULL,
    content text NOT NULL,
    chunk_index integer NOT NULL,
    is_enabled boolean DEFAULT true NOT NULL,
    start_at integer NOT NULL,
    end_at integer NOT NULL,
    pre_chunk_id character varying(36),
    next_chunk_id character varying(36),
    chunk_type character varying(20) DEFAULT 'text'::character varying NOT NULL,
    parent_chunk_id character varying(36),
    image_info text,
    relation_chunks jsonb,
    indirect_relation_chunks jsonb,
    created_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    deleted_at timestamp with time zone,
    metadata jsonb,
    tag_id character varying(36),
    status integer DEFAULT 0 NOT NULL,
    content_hash character varying(64),
    flags integer DEFAULT 1 NOT NULL,
    seq_id bigint DEFAULT nextval('public.chunks_seq_id_seq'::regclass) NOT NULL,
    video_info text,
    source_content text DEFAULT ''::text NOT NULL,
    content_revision integer DEFAULT 0 NOT NULL,
    index_status character varying(16) DEFAULT 'ready'::character varying NOT NULL,
    last_editor_id character varying(64) DEFAULT ''::character varying NOT NULL,
    context_header text DEFAULT ''::text NOT NULL,
    source_locators jsonb
);

COMMENT ON COLUMN public.chunks.video_info IS 'Video information in JSON format: {"url": string, "frame_count": int, "has_vlm_analysis": bool, "has_asr": bool, "video_summary": string, "asr_text": string, "frame_descriptions": string[]}';

CREATE TABLE public.knowledge_tag_relations (
    knowledge_id character varying(36) NOT NULL,
    tag_id character varying(36) NOT NULL,
    created_at timestamp with time zone DEFAULT now()
);

CREATE TABLE public.knowledge_tags (
    id character varying(36) NOT NULL,
    tenant_id bigint NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    name character varying(128) NOT NULL,
    color character varying(32),
    sort_order integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    deleted_at timestamp with time zone,
    seq_id bigint DEFAULT nextval('public.knowledge_tags_seq_id_seq'::regclass) NOT NULL
);

CREATE TABLE public.knowledges (
    id character varying(36) DEFAULT public.uuid_generate_v4() NOT NULL,
    tenant_id bigint NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    type character varying(50) NOT NULL,
    title character varying(255) NOT NULL,
    description text,
    source character varying(2048) NOT NULL,
    parse_status character varying(50) DEFAULT 'unprocessed'::character varying NOT NULL,
    enable_status character varying(50) DEFAULT 'enabled'::character varying NOT NULL,
    embedding_model_id character varying(64),
    file_name character varying(255),
    file_type character varying(50),
    file_size bigint,
    file_path text,
    file_hash character varying(64),
    storage_size bigint DEFAULT 0 NOT NULL,
    metadata jsonb,
    created_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    processed_at timestamp with time zone,
    error_message text,
    deleted_at timestamp with time zone,
    summary_status character varying(32) DEFAULT 'none'::character varying,
    last_faq_import_result json,
    channel character varying(50) DEFAULT 'web'::character varying NOT NULL,
    pending_subtasks_count integer DEFAULT 0 NOT NULL,
    custom_metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    folder_path character varying(1024) DEFAULT ''::character varying NOT NULL,
    profile jsonb
);

COMMENT ON COLUMN public.knowledges.channel IS 'Source channel of the knowledge: web, api, browser_extension, wechat, etc.';

CREATE TABLE public.wiki_folders (
    id character varying(36) NOT NULL,
    tenant_id bigint DEFAULT 0 NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    parent_id character varying(36) DEFAULT ''::character varying NOT NULL,
    name character varying(255) NOT NULL,
    path character varying(1024) DEFAULT ''::character varying NOT NULL,
    depth integer DEFAULT 0 NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone
);

CREATE TABLE public.wiki_page_issues (
    id character varying(36) NOT NULL,
    tenant_id bigint NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    slug character varying(255) NOT NULL,
    issue_type character varying(50) NOT NULL,
    description text NOT NULL,
    suspected_knowledge_ids jsonb,
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    reported_by character varying(100) NOT NULL,
    created_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    deleted_at timestamp with time zone
);

CREATE TABLE public.wiki_page_revisions (
    id character varying(36) NOT NULL,
    tenant_id bigint NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    page_id character varying(36) NOT NULL,
    slug character varying(255) NOT NULL,
    version integer NOT NULL,
    title character varying(512) DEFAULT ''::character varying NOT NULL,
    page_type character varying(32) DEFAULT 'summary'::character varying NOT NULL,
    status character varying(32) DEFAULT 'published'::character varying NOT NULL,
    content text DEFAULT ''::text NOT NULL,
    summary text DEFAULT ''::text NOT NULL,
    aliases jsonb DEFAULT '[]'::jsonb,
    edit_source character varying(16) DEFAULT ''::character varying NOT NULL,
    editor_id character varying(64) DEFAULT ''::character varying NOT NULL,
    edited_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.wiki_pages (
    id character varying(36) NOT NULL,
    tenant_id bigint NOT NULL,
    knowledge_base_id character varying(36) NOT NULL,
    slug character varying(255) NOT NULL,
    title character varying(512) DEFAULT ''::character varying NOT NULL,
    page_type character varying(32) DEFAULT 'summary'::character varying NOT NULL,
    status character varying(32) DEFAULT 'published'::character varying NOT NULL,
    content text DEFAULT ''::text NOT NULL,
    summary text DEFAULT ''::text NOT NULL,
    parent_slug character varying(255) DEFAULT ''::character varying NOT NULL,
    folder_id character varying(36) DEFAULT ''::character varying NOT NULL,
    category_path jsonb DEFAULT '[]'::jsonb,
    wiki_path character varying(1024) DEFAULT ''::character varying NOT NULL,
    depth integer DEFAULT 0 NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    source_refs jsonb DEFAULT '[]'::jsonb,
    chunk_refs jsonb DEFAULT '[]'::jsonb,
    in_links jsonb DEFAULT '[]'::jsonb,
    out_links jsonb DEFAULT '[]'::jsonb,
    page_metadata jsonb DEFAULT '{}'::jsonb,
    aliases jsonb DEFAULT '[]'::jsonb,
    version integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    last_edit_source character varying(16) DEFAULT ''::character varying NOT NULL,
    last_editor_id character varying(64) DEFAULT ''::character varying NOT NULL
);

COMMENT ON COLUMN public.wiki_pages.last_edit_source IS 'Author kind of the current version: pipeline | agent | user | revert ('''' = legacy, treated as pipeline)';

COMMENT ON COLUMN public.wiki_pages.last_editor_id IS 'User id of the caller that produced the current version (empty for background pipeline writes)';

ALTER TABLE ONLY public.chunk_images
    ADD CONSTRAINT chunk_images_pkey PRIMARY KEY (chunk_id, image_index);

ALTER TABLE ONLY public.chunk_revisions
    ADD CONSTRAINT chunk_revisions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.chunks
    ADD CONSTRAINT chunks_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.knowledge_tag_relations
    ADD CONSTRAINT knowledge_tag_relations_pkey PRIMARY KEY (knowledge_id, tag_id);

ALTER TABLE ONLY public.knowledge_tags
    ADD CONSTRAINT knowledge_tags_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.knowledges
    ADD CONSTRAINT knowledges_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.wiki_folders
    ADD CONSTRAINT wiki_folders_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.wiki_page_issues
    ADD CONSTRAINT wiki_page_issues_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.wiki_page_revisions
    ADD CONSTRAINT wiki_page_revisions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.wiki_pages
    ADD CONSTRAINT wiki_pages_pkey PRIMARY KEY (id);

CREATE INDEX idx_chunk_images_caption_trgm ON public.chunk_images USING gin (caption public.gin_trgm_ops) WITH (fastupdate=off);

CREATE INDEX idx_chunk_images_copies ON public.chunk_images USING btree (knowledge_base_id, tenant_id, image_key, updated_at, chunk_id, image_index);

CREATE INDEX idx_chunk_images_listing ON public.chunk_images USING btree (knowledge_base_id, tenant_id, created_at, chunk_id, image_index);

CREATE INDEX idx_chunk_images_ocr_trgm ON public.chunk_images USING gin (ocr_text public.gin_trgm_ops) WITH (fastupdate=off);

CREATE UNIQUE INDEX idx_chunk_revisions_chunk_revision ON public.chunk_revisions USING btree (chunk_id, revision);

CREATE INDEX idx_chunk_revisions_tenant_chunk ON public.chunk_revisions USING btree (tenant_id, chunk_id);

CREATE INDEX idx_chunks_kb_tenant ON public.chunks USING btree (knowledge_base_id, tenant_id);

CREATE INDEX idx_chunks_knowledge_enabled ON public.chunks USING btree (knowledge_id, is_enabled, deleted_at);

CREATE INDEX idx_chunks_parent_id ON public.chunks USING btree (parent_chunk_id);

CREATE UNIQUE INDEX idx_chunks_seq_id ON public.chunks USING btree (seq_id);

CREATE INDEX idx_chunks_tag ON public.chunks USING btree (tag_id);

CREATE INDEX idx_knowledge_tags_kb ON public.knowledge_tags USING btree (tenant_id, knowledge_base_id);

CREATE UNIQUE INDEX idx_knowledge_tags_kb_name ON public.knowledge_tags USING btree (tenant_id, knowledge_base_id, name);

CREATE UNIQUE INDEX idx_knowledge_tags_seq_id ON public.knowledge_tags USING btree (seq_id);

CREATE INDEX idx_knowledges_base_id ON public.knowledges USING btree (knowledge_base_id);

CREATE INDEX idx_knowledges_enable_status ON public.knowledges USING btree (enable_status);

CREATE INDEX idx_knowledges_folder_path ON public.knowledges USING btree (tenant_id, knowledge_base_id, folder_path);

CREATE INDEX idx_knowledges_kb_metadata_external_id ON public.knowledges USING btree (knowledge_base_id, ((metadata ->> 'external_id'::text)) text_pattern_ops) WHERE (deleted_at IS NULL);

CREATE INDEX idx_knowledges_parse_status ON public.knowledges USING btree (parse_status);

CREATE INDEX idx_knowledges_summary_status ON public.knowledges USING btree (summary_status);

CREATE INDEX idx_knowledges_tenant_id ON public.knowledges USING btree (tenant_id);

CREATE INDEX idx_ktr_knowledge ON public.knowledge_tag_relations USING btree (knowledge_id);

CREATE INDEX idx_ktr_tag ON public.knowledge_tag_relations USING btree (tag_id);

CREATE INDEX idx_wiki_folders_deleted_at ON public.wiki_folders USING btree (deleted_at);

CREATE INDEX idx_wiki_folders_parent ON public.wiki_folders USING btree (knowledge_base_id, parent_id);

CREATE UNIQUE INDEX idx_wiki_folders_parent_name ON public.wiki_folders USING btree (knowledge_base_id, parent_id, name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_wiki_page_issues_knowledge_base_id ON public.wiki_page_issues USING btree (knowledge_base_id);

CREATE INDEX idx_wiki_page_issues_slug ON public.wiki_page_issues USING btree (slug);

CREATE INDEX idx_wiki_page_issues_status ON public.wiki_page_issues USING btree (status);

CREATE INDEX idx_wiki_page_issues_tenant_id ON public.wiki_page_issues USING btree (tenant_id);

CREATE INDEX idx_wiki_page_revisions_kb_slug ON public.wiki_page_revisions USING btree (knowledge_base_id, slug);

CREATE UNIQUE INDEX idx_wiki_page_revisions_page_version ON public.wiki_page_revisions USING btree (page_id, version);

CREATE INDEX idx_wiki_pages_deleted_at ON public.wiki_pages USING btree (deleted_at);

CREATE INDEX idx_wiki_pages_folder ON public.wiki_pages USING btree (knowledge_base_id, folder_id);

CREATE INDEX idx_wiki_pages_kb_id ON public.wiki_pages USING btree (knowledge_base_id);

CREATE UNIQUE INDEX idx_wiki_pages_kb_slug ON public.wiki_pages USING btree (knowledge_base_id, slug) WHERE (deleted_at IS NULL);

CREATE INDEX idx_wiki_pages_page_type ON public.wiki_pages USING btree (knowledge_base_id, page_type);

CREATE INDEX idx_wiki_pages_source_refs ON public.wiki_pages USING gin (source_refs jsonb_path_ops);

CREATE INDEX idx_wiki_pages_tenant_id ON public.wiki_pages USING btree (tenant_id);

CREATE INDEX idx_wiki_pages_title_trgm ON public.wiki_pages USING gin (lower((title)::text) public.gin_trgm_ops);

CREATE OR REPLACE FUNCTION chunk_images_try_jsonb(raw TEXT) RETURNS JSONB
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF raw IS NULL OR raw NOT LIKE '[%' THEN
        RETURN NULL;
    END IF;
    RETURN raw::jsonb;
EXCEPTION WHEN others THEN
    RETURN NULL;
END $$;

-- chunk_images_sync re-projects one chunk. An update that leaves the images
-- alone (status, enabled flag, timestamps) patches the rows in place; none of
-- those columns is text-indexed, so it costs no index churn. Anything else
-- replaces the chunk's rows.
CREATE OR REPLACE FUNCTION chunk_images_sync() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    doc JSONB;
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.deleted_at IS NULL AND NEW.deleted_at IS NULL
       AND OLD.image_info IS NOT DISTINCT FROM NEW.image_info
       AND OLD.tenant_id = NEW.tenant_id AND OLD.knowledge_base_id = NEW.knowledge_base_id
       AND OLD.knowledge_id = NEW.knowledge_id AND OLD.chunk_type IS NOT DISTINCT FROM NEW.chunk_type THEN
        UPDATE chunk_images
        SET is_enabled = NEW.is_enabled, status = COALESCE(NEW.status, 0),
            created_at = NEW.created_at, updated_at = NEW.updated_at
        WHERE chunk_id = NEW.id;
        RETURN NULL;
    END IF;

    IF TG_OP <> 'INSERT' THEN
        DELETE FROM chunk_images WHERE chunk_id = OLD.id;
    END IF;
    IF TG_OP <> 'DELETE' AND NEW.deleted_at IS NULL THEN
        doc := chunk_images_try_jsonb(NEW.image_info);
        IF jsonb_typeof(doc) = 'array' THEN
            INSERT INTO chunk_images (
                chunk_id, image_index, tenant_id, knowledge_base_id, knowledge_id, chunk_type,
                image_key, url, original_url, caption, ocr_text, attrs,
                is_enabled, status, created_at, updated_at
            )
            SELECT NEW.id, (e.idx - 1)::int, NEW.tenant_id, NEW.knowledge_base_id, NEW.knowledge_id,
                   COALESCE(NEW.chunk_type, ''),
                   COALESCE(NULLIF(e.img->>'url', ''), NULLIF(e.img->>'original_url', ''),
                            NEW.id || '#' || (e.idx - 1)),
                   COALESCE(e.img->>'url', ''), COALESCE(e.img->>'original_url', ''),
                   COALESCE(e.img->>'caption', ''), COALESCE(e.img->>'ocr_text', ''),
                   CASE WHEN jsonb_typeof(e.img->'attrs'->'attrs') = 'object'
                        THEN e.img->'attrs'->'attrs' ELSE '{}'::jsonb END,
                   NEW.is_enabled, COALESCE(NEW.status, 0), NEW.created_at, NEW.updated_at
            FROM jsonb_array_elements(doc) WITH ORDINALITY AS e(img, idx)
            WHERE jsonb_typeof(e.img) = 'object';
        END IF;
    END IF;
    RETURN NULL;
END $$;

DROP TRIGGER IF EXISTS trg_chunk_images_insert ON chunks;
CREATE TRIGGER trg_chunk_images_insert AFTER INSERT ON chunks
    FOR EACH ROW WHEN (NEW.image_info LIKE '[%')
    EXECUTE FUNCTION chunk_images_sync();

-- Only the columns the projection copies re-sync it; a chunk whose image_info
-- neither was nor becomes an array has nothing to project.
DROP TRIGGER IF EXISTS trg_chunk_images_update ON chunks;
CREATE TRIGGER trg_chunk_images_update AFTER UPDATE ON chunks
    FOR EACH ROW WHEN (
        (OLD.image_info LIKE '[%' OR NEW.image_info LIKE '[%') AND (
            OLD.image_info IS DISTINCT FROM NEW.image_info
            OR OLD.is_enabled IS DISTINCT FROM NEW.is_enabled
            OR OLD.status IS DISTINCT FROM NEW.status
            OR OLD.deleted_at IS DISTINCT FROM NEW.deleted_at
            OR OLD.tenant_id IS DISTINCT FROM NEW.tenant_id
            OR OLD.knowledge_base_id IS DISTINCT FROM NEW.knowledge_base_id
            OR OLD.knowledge_id IS DISTINCT FROM NEW.knowledge_id
            OR OLD.chunk_type IS DISTINCT FROM NEW.chunk_type
            OR OLD.created_at IS DISTINCT FROM NEW.created_at
            OR OLD.updated_at IS DISTINCT FROM NEW.updated_at
        )
    )
    EXECUTE FUNCTION chunk_images_sync();

DROP TRIGGER IF EXISTS trg_chunk_images_delete ON chunks;
CREATE TRIGGER trg_chunk_images_delete AFTER DELETE ON chunks
    FOR EACH ROW WHEN (OLD.image_info LIKE '[%')
    EXECUTE FUNCTION chunk_images_sync();
