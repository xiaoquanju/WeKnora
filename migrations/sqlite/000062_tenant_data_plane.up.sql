-- Greenfield knowledge data plane: a workspace either shares the control-plane
-- database (default) or owns a dedicated PostgreSQL for knowledge data.
ALTER TABLE tenants
    ADD COLUMN knowledge_data_plane_mode VARCHAR(16) NOT NULL DEFAULT 'shared';

CREATE TABLE IF NOT EXISTS tenant_data_stores (
    tenant_id         INTEGER     PRIMARY KEY,
    status            VARCHAR(32) NOT NULL,
    connection_config TEXT,
    capabilities      TEXT,
    last_checked_at   DATETIME,
    created_by        VARCHAR(36),
    updated_by        VARCHAR(36),
    created_at        DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at        DATETIME
);

CREATE INDEX IF NOT EXISTS idx_tenant_data_stores_deleted_at
    ON tenant_data_stores (deleted_at);
