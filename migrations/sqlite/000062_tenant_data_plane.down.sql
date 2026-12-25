DROP INDEX IF EXISTS idx_tenant_data_stores_deleted_at;
DROP TABLE IF EXISTS tenant_data_stores;
-- The column is neither indexed nor part of a key, so SQLite 3.35+ (already
-- required by 000063's down) can drop it; leaving it would make a later
-- re-run of the up migration fail with a duplicate column.
ALTER TABLE tenants DROP COLUMN knowledge_data_plane_mode;
