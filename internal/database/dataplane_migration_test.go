package database

import (
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/Tencent/WeKnora/migrations"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/stretchr/testify/require"
)

// TestDataPlaneMigrationGroupLoads walks the whole data-plane group: versions
// are contiguous from 1 and every up file parses. internal/dataplane asserts
// that dataPlaneSchemaVersion equals the last version found here.
func TestDataPlaneMigrationGroupLoads(t *testing.T) {
	src, err := iofs.New(migrations.DataPlaneFS, "dataplane")
	require.NoError(t, err)
	defer func() { _ = src.Close() }()

	want := []string{
		"knowledge_plane",
		"retriever",
		"knowledge_parse_attempt",
		"wiki_page_contributions",
		"pg_graph",
	}
	version, err := src.First()
	require.NoError(t, err)
	for i, name := range want {
		require.Equal(t, uint(i+1), version)
		up, identifier, err := src.ReadUp(version)
		require.NoError(t, err)
		_ = up.Close()
		require.Contains(t, identifier, name)
		next, err := src.Next(version)
		if i == len(want)-1 {
			require.Error(t, err, "the data-plane group has a migration this test does not list")
			break
		}
		require.NoError(t, err)
		version = next
	}
}

func TestDataPlaneGroupHasNoControlPlaneTables(t *testing.T) {
	entries, err := fs.ReadDir(migrations.DataPlaneFS, "dataplane")
	require.NoError(t, err)
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}
		data, err := fs.ReadFile(migrations.DataPlaneFS, filepath.Join("dataplane", entry.Name()))
		require.NoError(t, err)
		upper := strings.ToUpper(string(data))
		controlPlaneTables := []string{
			"CREATE TABLE PUBLIC.TENANTS",
			"CREATE TABLE PUBLIC.USERS",
			"CREATE TABLE PUBLIC.KNOWLEDGE_BASES",
			"CREATE TABLE PUBLIC.TENANT_DATA_STORES",
		}
		for _, table := range controlPlaneTables {
			require.NotContains(t, upper, table, "%s must not create control-plane tables", entry.Name())
		}
	}
}

// TestDataPlaneGroupOmitsProcessingSpans locks processing spans to the control
// plane. ExcludePendingPostProcess joins them with task_pending_ops in the
// control DB, and the source-attempt fence's advisory locks are database-local,
// so a dedicated PG must neither create the table nor install the trigger.
func TestDataPlaneGroupOmitsProcessingSpans(t *testing.T) {
	entries, err := fs.ReadDir(migrations.DataPlaneFS, "dataplane")
	require.NoError(t, err)
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		data, err := fs.ReadFile(migrations.DataPlaneFS, filepath.Join("dataplane", entry.Name()))
		require.NoError(t, err)
		upper := strings.ToUpper(string(data))
		forbidden := []string{
			"CREATE TABLE PUBLIC.KNOWLEDGE_PROCESSING_SPANS",
			"CREATE SEQUENCE PUBLIC.KNOWLEDGE_PROCESSING_SPANS_ID_SEQ",
			"DROP TABLE IF EXISTS KNOWLEDGE_PROCESSING_SPANS",
			"CREATE OR REPLACE FUNCTION WIKI_SOURCE_ATTEMPT_FENCE",
			"CREATE TRIGGER TRG_WIKI_SOURCE_ATTEMPT_FENCE",
			"DROP FUNCTION IF EXISTS WIKI_SOURCE_ATTEMPT_FENCE()",
		}
		for _, stmt := range forbidden {
			require.NotContains(t, upper, stmt, "%s must not carry control-plane processing spans", entry.Name())
		}
	}
	control, err := fs.ReadFile(migrations.VersionedFS, "versioned/000055_knowledge_processing_spans.up.sql")
	require.NoError(t, err)
	require.Contains(t, strings.ToUpper(string(control)), "KNOWLEDGE_PROCESSING_SPANS",
		"control plane must still create the spans table")
}

func TestGroupedMigrationsDoNotOverwriteGlobalState(t *testing.T) {
	setMigrationState(144, false, "", true)
	t.Cleanup(func() { setMigrationState(0, false, "", false) })

	group := fstest.MapFS{
		"000001_group_a.up.sql":   &fstest.MapFile{Data: []byte("CREATE TABLE plane_a (id INTEGER PRIMARY KEY);")},
		"000001_group_a.down.sql": &fstest.MapFile{Data: []byte("DROP TABLE plane_a;")},
		"000002_group_b.up.sql":   &fstest.MapFile{Data: []byte("CREATE TABLE plane_b (id INTEGER PRIMARY KEY);")},
		"000002_group_b.down.sql": &fstest.MapFile{Data: []byte("DROP TABLE plane_b;")},
	}
	dbPath := filepath.Join(t.TempDir(), "plane.db")
	require.NoError(t, RunMigrationsWithOptions("sqlite3://unused", MigrationOptions{
		SQLiteDBPath:      dbPath,
		Source:            group,
		SourceSubdir:      ".",
		SkipStateTracking: true,
	}))

	version, dirty, ok := CachedMigrationVersion()
	require.True(t, ok)
	require.Equal(t, uint(144), version, "secondary migration groups must not clobber startup state")
	require.False(t, dirty)
	require.Empty(t, CachedMigrationError())

	// Running the group again is a no-op (version table lives with the group).
	require.NoError(t, RunMigrationsWithOptions("sqlite3://unused", MigrationOptions{
		SQLiteDBPath:      dbPath,
		Source:            group,
		SourceSubdir:      ".",
		SkipStateTracking: true,
	}))
}
