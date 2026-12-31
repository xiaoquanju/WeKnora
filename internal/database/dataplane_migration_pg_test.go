package database

import (
	"database/sql"
	"os"
	"strings"
	"testing"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// TestRunDataPlaneMigrationsOnPostgres exercises the real PostgreSQL runner
// against a throwaway ParadeDB database. It is opt-in because CI has no
// ParadeDB service; set WEKNORA_DATAPLANE_TEST_PG_URL to a postgres:// URL of
// an empty database.
func TestRunDataPlaneMigrationsOnPostgres(t *testing.T) {
	dsn := os.Getenv("WEKNORA_DATAPLANE_TEST_PG_URL")
	if dsn == "" {
		t.Skip("WEKNORA_DATAPLANE_TEST_PG_URL is not set")
	}
	require.NoError(t, RunDataPlaneMigrations(dsn))

	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	var count int
	err = db.QueryRow(`SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public' AND table_name IN
		('knowledges', 'chunks', 'wiki_pages', 'embeddings')`).Scan(&count)
	require.NoError(t, err)
	require.Equal(t, 4, count)

	err = db.QueryRow(`SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public' AND table_name IN
		('tenants', 'users', 'knowledge_bases')`).Scan(&count)
	require.NoError(t, err)
	require.Zero(t, count, "a data plane must not carry control-plane tables")

	// Idempotent on a second run.
	require.NoError(t, RunDataPlaneMigrations(dsn))
}

// TestDataPlaneColumnsMatchControlPlaneOnPostgres compares the applied schemas
// rather than the parsed SQL, so a snapshot that reads the same but applies
// differently (a skipped DO block, an extension-dependent column) is caught.
// Opt-in: it needs two empty databases.
func TestDataPlaneColumnsMatchControlPlaneOnPostgres(t *testing.T) {
	dataPlaneDSN := os.Getenv("WEKNORA_DATAPLANE_TEST_PG_URL")
	controlDSN := os.Getenv("WEKNORA_DATAPLANE_TEST_CONTROL_PG_URL")
	if dataPlaneDSN == "" || controlDSN == "" {
		t.Skip("WEKNORA_DATAPLANE_TEST_PG_URL and WEKNORA_DATAPLANE_TEST_CONTROL_PG_URL must both be set")
	}
	require.NoError(t, RunDataPlaneMigrations(dataPlaneDSN))
	require.NoError(t, RunMigrations(controlDSN))

	readColumns := func(dsn string) map[string][]string {
		db, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		quoted := make([]string, 0, len(knowledgePlaneTables))
		for _, table := range knowledgePlaneTables {
			quoted = append(quoted, "'"+table+"'")
		}
		rows, err := db.Query(`SELECT table_name, column_name FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name IN (` + strings.Join(quoted, ",") + `)
			ORDER BY table_name, column_name`)
		require.NoError(t, err)
		defer func() { _ = rows.Close() }()

		columns := make(map[string][]string, len(knowledgePlaneTables))
		for rows.Next() {
			var table, column string
			require.NoError(t, rows.Scan(&table, &column))
			columns[table] = append(columns[table], column)
		}
		require.NoError(t, rows.Err())
		return columns
	}

	dataPlaneColumns := readColumns(dataPlaneDSN)
	controlColumns := readColumns(controlDSN)
	for _, table := range knowledgePlaneTables {
		require.NotEmpty(t, dataPlaneColumns[table], "data plane is missing table %q", table)
		require.Equal(t, controlColumns[table], dataPlaneColumns[table],
			"applied columns of %q differ between the control plane and the data plane", table)
	}
}
