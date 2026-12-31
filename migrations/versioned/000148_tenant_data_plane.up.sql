-- Greenfield knowledge data plane: a workspace either shares the control-plane
-- database (default) or owns a dedicated PostgreSQL for knowledge data.
ALTER TABLE tenants
    ADD COLUMN IF NOT EXISTS knowledge_data_plane_mode VARCHAR(16) NOT NULL DEFAULT 'shared';

-- One row per bound dedicated workspace; status is 'active' or 'disabled'.
-- A workspace is retired by disabling its row, never by deleting it.
-- connection_config mirrors vector_stores:
-- Password/APIKey are AES-GCM encrypted by types.ConnectionConfig.Value().
CREATE TABLE IF NOT EXISTS tenant_data_stores (
    tenant_id         BIGINT      PRIMARY KEY,
    status            VARCHAR(32) NOT NULL,
    connection_config JSONB,
    capabilities      JSONB,
    last_checked_at   TIMESTAMPTZ,
    -- Background upgrade claim: the replica that owns the upgrade until then.
    upgrade_lease_owner VARCHAR(36),
    upgrade_lease_until TIMESTAMPTZ,
    created_by        VARCHAR(36),
    updated_by        VARCHAR(36),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
