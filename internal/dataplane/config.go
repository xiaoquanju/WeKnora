package dataplane

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/database"
	"github.com/Tencent/WeKnora/internal/types"
	secutils "github.com/Tencent/WeKnora/internal/utils"
	"github.com/golang-migrate/migrate/v4"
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
	// One plain host name or IP: pgx reads a comma as a multi-host list and a
	// leading slash as a Unix socket, neither of which the SSRF check judges.
	if strings.ContainsAny(host, ",/\\ \t\r\n") {
		return "", "", "", "", "", "", fmt.Errorf("dedicated data plane host %q is not a single host name", host)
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
// This is the early, user-facing check when a connection is bound; every
// later dial is checked again by the dialer itself (see dial.go).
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
	db, err := openProbeDB(dsn)
	if err != nil {
		return false, err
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

// bm25Prerequisites is the catalog state that decides whether migration
// 000002 can create embeddings_search_idx on a dedicated data plane.
type bm25Prerequisites struct {
	PGSearchAvailable    bool
	TextSearchInstalled  bool
	TextSearchConfigured bool
	IndexExists          bool
}

// check mirrors the branches of migrations/dataplane/000002_retriever.up.sql.
// The migration only warns when it cannot build the BM25 index, and a data
// plane migration cannot be re-run, so the gap must be caught before it runs.
//
// An installed pg_textsearch is the DBA's explicit choice and wins over a
// pg_search package that merely exists on the server: both register the bm25
// access method, so creating pg_search next to it would fail the migration.
func (p bm25Prerequisites) check() error {
	switch {
	case p.IndexExists:
		return nil
	case p.TextSearchInstalled && !p.TextSearchConfigured:
		return errors.New("pg_textsearch is installed but text search configuration " +
			"public.weknora_bm25 is missing; create it before binding the data plane")
	case p.TextSearchInstalled, p.PGSearchAvailable:
		return nil
	default:
		return errors.New("no BM25 extension: the data plane needs pg_search available, " +
			"or pg_textsearch preloaded and created (CREATE EXTENSION pg_textsearch)")
	}
}

// BM25Prerequisites fails when migrations would leave the data plane without
// a BM25 index, so keyword retrieval would only break at query time.
func BM25Prerequisites(ctx context.Context, cfg types.ConnectionConfig) error {
	dsn, err := GORMDSN(cfg)
	if err != nil {
		return err
	}
	db, err := openProbeDB(dsn)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	var p bm25Prerequisites
	if err := db.QueryRowContext(ctx, `
		SELECT
			EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_search'),
			EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_textsearch'),
			EXISTS (SELECT 1 FROM pg_ts_config c
				JOIN pg_namespace n ON n.oid = c.cfgnamespace
				WHERE n.nspname = 'public' AND c.cfgname = 'weknora_bm25'),
			EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public'
				AND indexname = 'embeddings_search_idx')
	`).Scan(&p.PGSearchAvailable, &p.TextSearchInstalled, &p.TextSearchConfigured, &p.IndexExists); err != nil {
		return fmt.Errorf("inspect dedicated data plane BM25 prerequisites: %w", err)
	}
	return p.check()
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

// MigrateURL builds the postgres:// URL used by golang-migrate. The data
// plane group always creates its retriever tables, so no skip_embedding
// option is passed. Migrations get connect_timeout but no statement_timeout: building an index
// may legitimately run longer than any request.
func MigrateURL(cfg types.ConnectionConfig) (string, error) {
	host, port, user, password, dbName, sslMode, err := resolveConfig(cfg)
	if err != nil {
		return "", err
	}
	// BuildPostgresURL encodes through url.URL; the result is extended, never
	// re-parsed, because a parse error would echo the URL (password included)
	// into logs.
	raw := database.BuildPostgresURL(user, password, host, port, dbName, sslMode, "false")
	return raw + "&connect_timeout=" + strconv.Itoa(timeoutSeconds(poolLimitsFromEnv().ConnectTimeout)), nil
}

// Probe checks a dedicated data plane and reports detected capabilities.
func Probe(ctx context.Context, cfg types.ConnectionConfig) (types.DataPlaneCapabilities, error) {
	var caps types.DataPlaneCapabilities
	dsn, err := GORMDSN(cfg)
	if err != nil {
		return caps, err
	}
	db, err := openProbeDB(dsn)
	if err != nil {
		return caps, err
	}
	defer func() { _ = db.Close() }()
	if err := db.PingContext(ctx); err != nil {
		return caps, fmt.Errorf("ping dedicated data plane: %w", err)
	}
	var hasVector, hasPGSearch, hasTextSearch, hasBM25Index bool
	// pg_indexes (not pg_index) has the indexname column.
	if err := db.QueryRowContext(ctx, `
		SELECT
			EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector'),
			EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_search'),
			EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_textsearch'),
			EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public'
				AND indexname = 'embeddings_search_idx')
	`).Scan(&hasVector, &hasPGSearch, &hasTextSearch, &hasBM25Index); err != nil {
		return caps, fmt.Errorf("inspect dedicated data plane extensions: %w", err)
	}
	var version string
	if err := db.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		return caps, fmt.Errorf("read dedicated data plane version: %w", err)
	}
	caps.ServerVersion = version
	caps.HasVector = hasVector
	caps.HasBM25Index = hasBM25Index
	// Same precedence as the retriever's dialect detection.
	switch {
	case hasPGSearch:
		caps.BM25Dialect = "pg_search"
	case hasTextSearch:
		caps.BM25Dialect = "pg_textsearch"
	}
	return caps, nil
}

// dataPlaneSchemaVersion is the highest version in the data plane migration
// group; a plane below it has no retriever tables or indexes yet.
const dataPlaneSchemaVersion uint = 5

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
	version, dirty, err := dataPlaneSchemaState(migrateURL)
	if err != nil {
		if !errors.Is(err, migrate.ErrNilVersion) {
			return caps, fmt.Errorf("read dedicated data plane schema version: %w", err)
		}
		version, dirty = 0, false
	}
	caps.SchemaVersion = version
	caps.SchemaDirty = dirty
	caps.RetrieverReady = caps.HasVector && caps.BM25Dialect != "" && caps.HasBM25Index &&
		version >= dataPlaneSchemaVersion && !dirty
	return caps, nil
}
