-- Fencing token of a document's parse attempts. Mirrors control-plane
-- migration 000150: a dedicated plane cannot see the control-plane attempt
-- fence, so writes on behalf of an attempt re-check this column instead.
ALTER TABLE knowledges
    ADD COLUMN IF NOT EXISTS parse_attempt INTEGER NOT NULL DEFAULT 0;
