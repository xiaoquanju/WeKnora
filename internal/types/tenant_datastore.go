package types

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"time"

	"gorm.io/gorm"
)

// TenantDataStoreStatus is the lifecycle state of a dedicated knowledge data plane.
type TenantDataStoreStatus string

const (
	// DataStorePreparing means the target PostgreSQL is being probed/migrated.
	DataStorePreparing TenantDataStoreStatus = "preparing"
	// DataStoreActive means the data plane is ready to serve knowledge traffic.
	DataStoreActive TenantDataStoreStatus = "active"
	// DataStoreFailed means the last probe or migration failed.
	DataStoreFailed TenantDataStoreStatus = "failed"
	// DataStoreDisabled means the data plane was intentionally turned off.
	DataStoreDisabled TenantDataStoreStatus = "disabled"
)

// IsValid reports whether s is a supported lifecycle status.
func (s TenantDataStoreStatus) IsValid() bool {
	switch s {
	case DataStorePreparing, DataStoreActive, DataStoreFailed, DataStoreDisabled:
		return true
	default:
		return false
	}
}

// DataPlaneCapabilities records what the dedicated PostgreSQL can actually do.
// It is populated by the probe run before a tenant is marked dedicated.
type DataPlaneCapabilities struct {
	RetrieverReady bool   `json:"retriever_ready,omitempty"`
	ServerVersion  string `json:"server_version,omitempty"`
	HasVector      bool   `json:"has_vector,omitempty"`
	// HasPGSearch keeps its JSON name for frontend compatibility, but means
	// "has any BM25 dialect" (pg_search or pg_textsearch).
	HasPGSearch        bool   `json:"has_pg_search,omitempty"`
	HasTextSearch      bool   `json:"has_text_search,omitempty"`
	HasBM25Index       bool   `json:"has_bm25_index,omitempty"`
	BM25Dialect        string `json:"bm25_dialect,omitempty"`
	BM25DialectVersion string `json:"bm25_dialect_version,omitempty"`
	SchemaVersion      uint   `json:"schema_version,omitempty"`
}

// Value implements driver.Valuer.
func (c DataPlaneCapabilities) Value() (driver.Value, error) {
	return json.Marshal(c)
}

// Scan implements sql.Scanner.
func (c *DataPlaneCapabilities) Scan(value interface{}) error {
	if value == nil {
		return nil
	}
	var b []byte
	switch v := value.(type) {
	case []byte:
		b = v
	case string:
		b = []byte(v)
	default:
		return fmt.Errorf("data plane capabilities: unsupported scan type %T", value)
	}
	return json.Unmarshal(b, c)
}

// TenantDataStore describes the dedicated knowledge data plane of one tenant.
// There is exactly one row per dedicated tenant; shared tenants have no row.
// ConnectionConfig reuses the vector store config type so Password/APIKey keep
// the same AES-GCM-at-rest semantics without a second encryption scheme.
type TenantDataStore struct {
	TenantID         uint64                `json:"tenant_id" gorm:"primaryKey"`
	Status           TenantDataStoreStatus `json:"status" gorm:"type:varchar(32);not null"`
	ConnectionConfig ConnectionConfig      `json:"connection_config" gorm:"type:json"`
	Capabilities     DataPlaneCapabilities `json:"capabilities" gorm:"type:json"`
	LastCheckedAt    *time.Time            `json:"last_checked_at,omitempty"`
	CreatedBy        string                `json:"created_by,omitempty" gorm:"type:varchar(36)"`
	UpdatedBy        string                `json:"updated_by,omitempty" gorm:"type:varchar(36)"`
	CreatedAt        time.Time             `json:"created_at"`
	UpdatedAt        time.Time             `json:"updated_at"`
	DeletedAt        gorm.DeletedAt        `json:"deleted_at" gorm:"index"`
}

// TableName returns the table name for TenantDataStore.
func (TenantDataStore) TableName() string { return "tenant_data_stores" }

// IsUsable reports whether traffic may be routed to this data plane.
func (s *TenantDataStore) IsUsable() bool {
	return s != nil && s.Status == DataStoreActive
}

// Masked returns a copy safe to expose through management APIs.
func (s TenantDataStore) Masked() TenantDataStore {
	s.ConnectionConfig = s.ConnectionConfig.MaskSensitiveFields()
	return s
}

// WithDataPlaneIDGuard marks ctx as serving an external caller. Routable IDs
// such a caller supplies may only open another tenant's dedicated plane after
// the caller is shown to reach that tenant. The marker survives
// logger.CloneContext, so work detached from a request (async QA, ingestion)
// stays guarded; tasks started by the scheduler or a queue worker never carry
// it and keep routing freely.
func WithDataPlaneIDGuard(ctx context.Context) context.Context {
	return context.WithValue(ctx, DataPlaneIDGuardContextKey, true)
}

// DataPlaneIDGuardEnabled reports whether ctx was marked by WithDataPlaneIDGuard.
func DataPlaneIDGuardEnabled(ctx context.Context) bool {
	enabled, _ := ctx.Value(DataPlaneIDGuardContextKey).(bool)
	return enabled
}
