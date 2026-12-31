-- Migration: 000149_wiki_ingest_results_drop_knowledge_fk
-- Description: wiki_ingest_results is control-plane state. It is keyed by the
--              queue row that owns it, read together with task_pending_ops,
--              knowledge_processing_spans and task_dead_letters, and written
--              inside control-plane transactions. knowledges, however, lives
--              on the knowledge plane: a dedicated workspace has no
--              control-plane document row at all, so the foreign key added by
--              000142 makes the first Wiki ingest insert fail with a foreign
--              key violation, and its ON DELETE CASCADE can never reach the
--              plane that owns the document.
--
--              The cascade is replaced by an explicit delete in the document
--              hard-delete and knowledge-base delete paths, which run against
--              the control plane. SQLite keeps the constraint: Lite is a
--              single database, where the cascade is still correct.

DO $$ BEGIN RAISE NOTICE '[Migration 000149] Dropping wiki_ingest_results -> knowledges foreign key'; END $$;

ALTER TABLE wiki_ingest_results
    DROP CONSTRAINT IF EXISTS wiki_ingest_results_knowledge_id_fkey;

DO $$ BEGIN RAISE NOTICE '[Migration 000149] Foreign key dropped'; END $$;
