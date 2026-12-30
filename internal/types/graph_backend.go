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

// GraphBackend returns the configured graph backend. Anything other than an
// explicit "postgres" keeps the graph feature off.
func GraphBackend() string {
	if strings.EqualFold(strings.TrimSpace(os.Getenv("GRAPH_BACKEND")), GraphBackendPostgres) {
		return GraphBackendPostgres
	}
	return GraphBackendNone
}

// GraphEnabled reports whether graph extraction and retrieval may run.
func GraphEnabled() bool {
	return GraphBackend() == GraphBackendPostgres
}
