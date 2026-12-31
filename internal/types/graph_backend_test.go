package types

import "testing"

func TestGraphBackendIsOffOnSQLite(t *testing.T) {
	t.Setenv("GRAPH_BACKEND", "postgres")
	t.Setenv("DB_DRIVER", "postgres")
	if !GraphEnabled() {
		t.Fatal("GRAPH_BACKEND=postgres on PostgreSQL must enable the graph")
	}
	t.Setenv("DB_DRIVER", "sqlite")
	if GraphEnabled() {
		t.Fatal("SQLite has no graph tables; the graph must stay off")
	}
	if !GraphBackendRequested() {
		t.Fatal("the request is still visible so startup can warn about it")
	}
}
