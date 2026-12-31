// Package migrations embeds versioned PostgreSQL and SQLite SQL migration files.
package migrations

import "embed"

// VersionedFS embeds PostgreSQL versioned migration SQL files.
//
//go:embed versioned/*.sql
var VersionedFS embed.FS

// SQLiteFS embeds SQLite migration SQL files.
//
//go:embed sqlite/*.sql
var SQLiteFS embed.FS

// DataPlaneFS embeds the knowledge-plane and retriever migrations applied to
// a dedicated tenant PostgreSQL. It deliberately contains no control-plane
// tables (tenants, users, knowledge_bases, permissions, ...).
//
//go:embed dataplane/*.sql
var DataPlaneFS embed.FS
