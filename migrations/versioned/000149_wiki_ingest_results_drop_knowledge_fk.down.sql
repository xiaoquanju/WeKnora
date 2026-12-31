-- Migration: 000149_wiki_ingest_results_drop_knowledge_fk (rollback)
-- The constraint is re-added NOT VALID: rows written while it was absent may
-- have no control-plane document (a dedicated workspace never has one), and
-- validating them would fail the rollback. New writes are still checked.

DO $$ BEGIN RAISE NOTICE '[Migration 000149 DOWN] Restoring wiki_ingest_results foreign key'; END $$;

ALTER TABLE wiki_ingest_results
    ADD CONSTRAINT wiki_ingest_results_knowledge_id_fkey
        FOREIGN KEY (knowledge_id) REFERENCES knowledges(id) ON DELETE CASCADE NOT VALID;

DO $$ BEGIN RAISE NOTICE '[Migration 000149 DOWN] Foreign key restored (NOT VALID)'; END $$;
