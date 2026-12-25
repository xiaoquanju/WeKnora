DROP TABLE IF EXISTS chunk_images;
DROP TABLE IF EXISTS knowledge_tag_relations;
DROP TABLE IF EXISTS wiki_page_issues;
DROP TABLE IF EXISTS wiki_page_revisions;
DROP TABLE IF EXISTS wiki_folders;
DROP TABLE IF EXISTS wiki_pages;
DROP TABLE IF EXISTS knowledge_tags;
DROP TABLE IF EXISTS chunk_revisions;
DROP TABLE IF EXISTS chunks;
DROP TABLE IF EXISTS knowledges;
-- The sequences are not OWNED BY their columns, so dropping the tables leaves
-- them behind; a re-run of the up migration would silently reuse them.
DROP SEQUENCE IF EXISTS public.knowledge_tags_seq_id_seq;
DROP SEQUENCE IF EXISTS public.chunks_seq_id_seq;
DROP FUNCTION IF EXISTS chunk_images_sync();
DROP FUNCTION IF EXISTS chunk_images_try_jsonb(TEXT);
