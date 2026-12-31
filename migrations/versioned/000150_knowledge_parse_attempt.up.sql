-- Migration: 000150_knowledge_parse_attempt
-- Description: parse_attempt is the fencing token of a document's parse
--              attempts, stored on the row it guards. The attempt counter
--              itself stays in knowledge_processing_spans (control plane);
--              a dedicated workspace keeps knowledges on another database,
--              where no control-plane lock can reach. Every new attempt
--              stamps its number here (monotonically) and every write made
--              on behalf of an attempt re-checks parse_attempt <= attempt in
--              the same data-plane transaction, so a superseded delivery
--              becomes a no-op regardless of which database it writes to.
--              Existing rows start at 0, which every attempt may still write.

DO $$ BEGIN RAISE NOTICE '[Migration 000150] Adding knowledges.parse_attempt'; END $$;

ALTER TABLE knowledges
    ADD COLUMN IF NOT EXISTS parse_attempt INTEGER NOT NULL DEFAULT 0;
