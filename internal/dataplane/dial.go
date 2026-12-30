package dataplane

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"time"

	"github.com/Tencent/WeKnora/internal/database"
	secutils "github.com/Tencent/WeKnora/internal/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/lib/pq"
)

// Every connection to a dedicated plane goes through the outbound SSRF policy
// at dial time, not only when the connection is first bound: a host name that
// passed at bind time may later resolve to an internal address. Pools (pgx),
// probes and migrations (lib/pq) all dial through ssrfDial.
//
// Name resolution is left to the dialer so that SSRF_WHITELIST entries written
// as host names keep matching; pgx would otherwise resolve first and hand the
// dialer bare IPs.
func ssrfDial(ctx context.Context, network, addr string) (net.Conn, error) {
	return secutils.SSRFSafeDialContext(ctx, network, addr)
}

// pqDialer adapts ssrfDial to lib/pq.
type pqDialer struct{}

func (pqDialer) Dial(network, address string) (net.Conn, error) {
	return ssrfDial(context.Background(), network, address)
}

func (pqDialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return ssrfDial(ctx, network, address)
}

func (pqDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return ssrfDial(ctx, network, address)
}

// openProbeDB opens a short-lived lib/pq handle on a dedicated plane.
func openProbeDB(dsn string) (*sql.DB, error) {
	connector, err := pq.NewConnector(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dedicated data plane connection: %w", err)
	}
	connector.Dialer(pqDialer{})
	return sql.OpenDB(connector), nil
}

// openPoolDB opens the pgx-backed *sql.DB that a tenant's GORM pool wraps.
func openPoolDB(dsn string) (*sql.DB, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dedicated data plane connection: %w", err)
	}
	cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) {
		return []string{host}, nil
	}
	cfg.DialFunc = ssrfDial
	return stdlib.OpenDB(*cfg), nil
}

// migrateDataPlane applies the data plane migration group, dialling through
// the SSRF policy.
func migrateDataPlane(migrateURL string) error {
	opts := database.DataPlaneMigrationOptions()
	opts.PostgresDialer = pqDialer{}
	return database.RunMigrationsWithOptions(migrateURL, opts)
}

// dataPlaneSchemaState reads the version of the data plane migration group.
func dataPlaneSchemaState(migrateURL string) (uint, bool, error) {
	opts := database.DataPlaneMigrationOptions()
	opts.PostgresDialer = pqDialer{}
	return database.GetMigrationVersionWithOptions(migrateURL, opts)
}
