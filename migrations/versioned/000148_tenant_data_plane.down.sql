-- Rolling back would turn every dedicated workspace into a shared one whose
-- knowledge rows live in a database nothing points at any more. Refuse while
-- such workspaces exist; retire them first.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM tenants WHERE knowledge_data_plane_mode = 'dedicated') THEN
        RAISE EXCEPTION 'cannot roll back 000148: dedicated workspaces still exist';
    END IF;
END $$;

DROP TABLE IF EXISTS tenant_data_stores;
ALTER TABLE tenants DROP COLUMN IF EXISTS knowledge_data_plane_mode;
