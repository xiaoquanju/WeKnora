DROP INDEX IF EXISTS idx_tenant_data_stores_deleted_at;
DROP TABLE IF EXISTS tenant_data_stores;
ALTER TABLE tenants DROP COLUMN IF EXISTS knowledge_data_plane_mode;
