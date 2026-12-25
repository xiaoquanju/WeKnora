package dataplane

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/database"
	"github.com/Tencent/WeKnora/internal/types"
	secutils "github.com/Tencent/WeKnora/internal/utils"
	"github.com/Tencent/WeKnora/migrations"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/lib/pq" // registers the "postgres" driver for lib/pq migrate probes
)

// resolveConfig turns the stored (already decrypted) ConnectionConfig into
// the concrete connection fields a dedicated knowledge data plane needs.
func resolveConfig(cfg types.ConnectionConfig) (host, port, user, password, dbName, sslMode string, err error) {
	host = strings.TrimSpace(cfg.Host)
	port = ""
	if cfg.Port > 0 {
		port = strconv.Itoa(cfg.Port)
	}
	if host == "" && strings.TrimSpace(cfg.Addr) != "" {
		var portErr error
		host, port, portErr = splitHostPort(cfg.Addr)
		if portErr != nil {
			return "", "", "", "", "", "", portErr
		}
	}
	user = strings.TrimSpace(cfg.Username)
	password = cfg.Password
	dbName = strings.TrimSpace(cfg.Database)
	sslMode, err = database.ParsePostgresSSLMode(cfg.SSLMode)
	if err != nil {
		return "", "", "", "", "", "", err
	}
	if host == "" || user == "" || dbName == "" {
		return "", "", "", "", "", "", fmt.Errorf(
			"dedicated data plane connection config requires host, username and database")
	}
	return host, port, user, password, dbName, sslMode, nil
}

func splitHostPort(addr string) (string, string, error) {
	// A bare host keeps the PostgreSQL default port; host:port is split strictly.
	if !strings.Contains(addr, ":") {
		return addr, "", nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", "", fmt.Errorf("invalid dedicated data plane address %q: %w", addr, err)
	}
	return strings.Trim(host, "[]"), port, nil
}

// defaultPostgresPort is assumed for a bare host so the SSRF policy judges the
// same address the data plane would actually dial.
const defaultPostgresPort = "5432"

// connectionDialAddress returns the host:port a data plane would dial for cfg.
func connectionDialAddress(cfg types.ConnectionConfig) (string, error) {
	host := strings.TrimSpace(cfg.Host)
	port := ""
	if cfg.Port > 0 {
		port = strconv.Itoa(cfg.Port)
	}
	if host == "" && strings.TrimSpace(cfg.Addr) != "" {
		var err error
		host, port, err = splitHostPort(strings.TrimSpace(cfg.Addr))
		if err != nil {
			return "", err
		}
	}
	if host == "" {
		return "", fmt.Errorf("dedicated data plane connection config requires a host")
	}
	if port == "" {
		port = defaultPostgresPort
	}
	return net.JoinHostPort(host, port), nil
}

// ValidateConnectionAddr applies the outbound SSRF policy to a caller-supplied
// data-plane connection. Binding a plane makes the server dial a PostgreSQL the
// caller named and run migrations on it, so the address is a user-input
// boundary exactly like a vector-store endpoint: a blocked target must never
// trigger an outbound connection.
//
// A whitelisted host passes untouched (SSRF_WHITELIST / SSRF_WHITELIST_EXTRA),
// which is how an operator opts a customer's database in. Note that
// PostgreSQL's default port is on the policy's blocked-port list, so a
// dedicated database normally needs an explicit allow-list entry.
//
// Stored configurations are trusted and are NOT re-validated: this runs only
// where a caller supplies a new connection.
func ValidateConnectionAddr(cfg types.ConnectionConfig) error {
	addr, err := connectionDialAddress(cfg)
	if err != nil {
		return err
	}
	if err := secutils.ValidateURLForSSRF(addr); err != nil {
		return errors.New(secutils.FormatSSRFError("数据平面连接地址", addr, err))
	}
	return nil
}

// ControlPlaneTablesPresent reports whether the target database already holds
// WeKnora control-plane tables. A dedicated plane must never be pointed at a
// control-plane database: both migration chains use golang-migrate's default
// schema_migrations table, so their version numbers would collide (the
// control chain is far ahead, which would silently skip every data-plane
// migration), and the tenant's knowledge rows would be read back through a
// handle that also carries every other tenant's control data.
func ControlPlaneTablesPresent(ctx context.Context, cfg types.ConnectionConfig) (bool, error) {
	dsn, err := GORMDSN(cfg)
	if err != nil {
		return false, err
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return false, fmt.Errorf("open dedicated data plane for control-plane check: %w", err)
	}
	defer func() { _ = db.Close() }()
	var present bool
	if err := db.QueryRowContext(ctx, `
		SELECT to_regclass('public.tenants') IS NOT NULL
		    OR to_regclass('public.knowledge_bases') IS NOT NULL
	`).Scan(&present); err != nil {
		return false, fmt.Errorf("inspect dedicated data plane for control-plane tables: %w", err)
	}
	return present, nil
}

// GORMDSN builds the key=value DSN used by the per-tenant gorm handle.
//
// connect_timeout makes a dial to an unreachable tenant fail fast;
// statement_timeout (a server runtime parameter) bounds one tenant's runaway
// query on its own plane. application_name lets a DBA attribute sessions.
func GORMDSN(cfg types.ConnectionConfig) (string, error) {
	host, port, user, password, dbName, sslMode, err := resolveConfig(cfg)
	if err != nil {
		return "", err
	}
	limits := poolLimitsFromEnv()
	dsn := database.BuildPostgresGORMDSN(host, port, user, password, dbName, sslMode)
	dsn += " connect_timeout=" + strconv.Itoa(timeoutSeconds(limits.ConnectTimeout))
	dsn += " application_name=weknora-dataplane"
	if limits.StatementTimeout > 0 {
		dsn += " statement_timeout=" + strconv.FormatInt(limits.StatementTimeout.Milliseconds(), 10)
	}
	return dsn, nil
}

// timeoutSeconds rounds up: libpq treats connect_timeout=0 as "wait forever".
func timeoutSeconds(d time.Duration) int {
	s := int((d + time.Second - 1) / time.Second)
	if s < 1 {
		s = 1
	}
	return s
}

// MigrateURL builds the postgres:// URL used by golang-migrate.
// skipEmbedding is always false for a dedicated data plane: its retriever
// tables (embeddings + BM25/HNSW indexes) are part of the schema we own.
// Migrations get connect_timeout but no statement_timeout: building an index
// may legitimately run longer than any request.
func MigrateURL(cfg types.ConnectionConfig) (string, error) {
	host, port, user, password, dbName, sslMode, err := resolveConfig(cfg)
	if err != nil {
		return "", err
	}
	raw := database.BuildPostgresURL(user, password, host, port, dbName, sslMode, "false")
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("build dedicated data plane migrate URL: %w", err)
	}
	q := u.Query()
	q.Set("connect_timeout", strconv.Itoa(timeoutSeconds(poolLimitsFromEnv().ConnectTimeout)))
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// Probe checks a dedicated data plane and reports detected capabilities.
func Probe(ctx context.Context, cfg types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
	var caps types.DataPlaneCapabilities
	dsn, err := GORMDSN(cfg)
	if err != nil {
		return caps, err
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return caps, fmt.Errorf("open dedicated data plane for probe: %w", err)
	}
	defer func() { _ = db.Close() }()
	if err := db.PingContext(ctx); err != nil {
		return caps, fmt.Errorf("ping dedicated data plane: %w", err)
	}
	var hasVector, hasPGSearch bool
	if err := db.QueryRowContext(ctx, `
		SELECT
			EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector'),
			EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_search')
	`).Scan(&hasVector, &hasPGSearch); err != nil {
		return caps, fmt.Errorf("inspect dedicated data plane extensions: %w", err)
	}
	var version string
	if err := db.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		return caps, fmt.Errorf("read dedicated data plane version: %w", err)
	}
	caps.ServerVersion = version
	caps.HasVector = hasVector
	caps.HasPGSearch = hasPGSearch
	caps.RetrieverReady = hasVector && hasPGSearch
	return caps, nil
}

// dataPlaneSchemaVersion is the highest version in the data plane migration
// group; a plane below it has no retriever tables or indexes yet.
const dataPlaneSchemaVersion uint = 4

// Capabilities reports a consistent capability snapshot after migrations have
// been applied. Probe alone runs against the pre-migration state, so persisting
// its result would record has_vector=false next to retriever_ready=true.
func Capabilities(ctx context.Context, cfg types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
	caps, err := Probe(ctx, cfg)
	if err != nil {
		return caps, err
	}
	migrateURL, err := MigrateURL(cfg)
	if err != nil {
		return caps, err
	}
	version, dirty, err := database.GetMigrationVersionWithOptions(migrateURL, database.MigrationOptions{
		Source:            migrations.DataPlaneFS,
		SourceSubdir:      "dataplane",
		SkipStateTracking: true,
	})
	if err != nil {
		if !errors.Is(err, migrate.ErrNilVersion) {
			return caps, fmt.Errorf("read dedicated data plane schema version: %w", err)
		}
		version, dirty = 0, false
	}
	caps.SchemaVersion = version
	caps.RetrieverReady = caps.HasVector && caps.HasPGSearch &&
		version >= dataPlaneSchemaVersion && !dirty
	return caps, nil
}
