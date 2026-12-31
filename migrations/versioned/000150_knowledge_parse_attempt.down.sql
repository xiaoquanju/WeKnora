-- Migration: 000150_knowledge_parse_attempt (rollback)
ALTER TABLE knowledges DROP COLUMN IF EXISTS parse_attempt;
