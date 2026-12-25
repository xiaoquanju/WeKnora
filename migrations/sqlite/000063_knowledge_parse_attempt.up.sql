-- Fencing token of a document's parse attempts (see versioned 000150). Lite is
-- a single database, so the span fence already covers it; the column keeps
-- the schema identical to the PostgreSQL chain.
ALTER TABLE knowledges ADD COLUMN parse_attempt INTEGER NOT NULL DEFAULT 0;
