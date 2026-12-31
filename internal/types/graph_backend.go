package types

import (
	"os"
	"strings"
)

// GRAPH_BACKEND is the sole knowledge graph switch. The graph data lives in
// the tenant's knowledge data plane (control-plane PostgreSQL for shared
// tenants, the dedicated PostgreSQL for isolated tenants), so no separate
// graph database connection has to be configured.
const (
	GraphBackendNone     = "none"
	GraphBackendPostgres = "postgres"
)

// GraphBackend returns the effective graph backend. Anything other than an
// explicit "postgres" keeps the graph feature off, and so does SQLite (Lite):
// it has no graph tables.
func GraphBackend() string {
	if GraphBackendRequested() && !strings.EqualFold(strings.TrimSpace(os.Getenv("DB_DRIVER")), "sqlite") {
		return GraphBackendPostgres
	}
	return GraphBackendNone
}

// GraphBackendRequested reports whether GRAPH_BACKEND=postgres is configured,
// regardless of whether the database can serve it.
func GraphBackendRequested() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("GRAPH_BACKEND")), GraphBackendPostgres)
}

// GraphEnabled reports whether graph extraction and retrieval may run.
func GraphEnabled() bool {
	return GraphBackend() == GraphBackendPostgres
}
