package types

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"time"
)

// TenantDataStoreStatus is the lifecycle state of a dedicated knowledge data plane.
type TenantDataStoreStatus string

// A store row exists only once a dedicated plane has been bound successfully,
// so there is no "preparing" or "failed" state: an unbound workspace simply has
// no row, and a failed upgrade is recorded in Capabilities.UpgradeError.
const (
	// DataStoreActive means the data plane is serving knowledge traffic.
	DataStoreActive TenantDataStoreStatus = "active"
	// DataStoreDisabled means the data plane was turned off (by an operator,
	// or because the workspace was deleted). Its data is kept.
	DataStoreDisabled TenantDataStoreStatus = "disabled"
)

// DataPlaneCapabilities records what a dedicated PostgreSQL can do, as probed
// after its migrations ran.
type DataPlaneCapabilities struct {
	// RetrieverReady = HasVector && BM25 dialect present && HasBM25Index &&
	// schema current and clean.
	RetrieverReady bool   `json:"retriever_ready,omitempty"`
	ServerVersion  string `json:"server_version,omitempty"`
	HasVector      bool   `json:"has_vector,omitempty"`
	// BM25Dialect is "pg_search" (ParadeDB) or "pg_textsearch"; empty when
	// neither extension is installed.
	BM25Dialect   string `json:"bm25_dialect,omitempty"`
	HasBM25Index  bool   `json:"has_bm25_index,omitempty"`
	SchemaVersion uint   `json:"schema_version,omitempty"`
	SchemaDirty   bool   `json:"schema_dirty,omitempty"`
	// UpgradeError is set when the last schema upgrade failed. It is a fixed
	// message; the underlying error only goes to the server log.
	UpgradeError string `json:"upgrade_error,omitempty"`
	// UpgradeAttempts counts consecutive failed upgrades since the last
	// success; it drives the retry backoff.
	UpgradeAttempts int `json:"upgrade_attempts,omitempty"`
	// NextUpgradeAt is when the background sweep retries a failed upgrade.
	// Nil after a failure means no automatic retry: the plane stopped partway
	// through a migration (SchemaDirty) and needs an operator.
	NextUpgradeAt *time.Time `json:"next_upgrade_at,omitempty"`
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
	// UpgradeLeaseOwner / UpgradeLeaseUntil are the background upgrade claim:
	// a replica owns the plane's upgrade until the lease expires.
	UpgradeLeaseOwner *string    `json:"-" gorm:"type:varchar(36)"`
	UpgradeLeaseUntil *time.Time `json:"-"`
	CreatedBy         string     `json:"created_by,omitempty" gorm:"type:varchar(36)"`
	UpdatedBy         string     `json:"updated_by,omitempty" gorm:"type:varchar(36)"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

// TableName returns the table name for TenantDataStore.
func (TenantDataStore) TableName() string { return "tenant_data_stores" }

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
