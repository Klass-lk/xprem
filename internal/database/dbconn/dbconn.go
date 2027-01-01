// Package dbconn opens every connection to the control-plane database, so
// that a plain Postgres URL and an Aurora DSQL endpoint go through the same
// code. It is a leaf package: the pool, the migration runner and the lock
// helpers all build their connections here, and none of them needs to know
// which dialect is on the other end beyond calling IsDSQL.
//
// Aurora DSQL speaks the Postgres wire protocol but authenticates with
// short-lived IAM tokens instead of a password: each new connection needs a
// fresh token, signed with the process's AWS credentials. A token is only
// checked when the connection is made, so a connection outlives its token;
// DSQL itself closes connections after an hour, which is why the pool's
// connection lifetime is capped below that.
package dbconn

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	dsqlauth "github.com/aws/aws-sdk-go-v2/feature/dsql/auth"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// DSQL closes a connection after 60 minutes; recycling it before that keeps
// the pool from handing out a connection that is about to be cut mid-query.
const dsqlMaxConnLifetime = 55 * time.Minute

// tokenLifetime only has to cover the TLS handshake and the startup message:
// the token is checked once, when the connection is made.
const tokenLifetime = 15 * time.Minute

// dsqlHostSuffix matches cluster endpoints, <id>.dsql.<region>.on.aws.
const dsqlHostSuffix = ".on.aws"

// IsDSQL reports whether connStr points at Aurora DSQL: DB_DIALECT=dsql forces
// it (a VPC endpoint or a proxy hides the cluster hostname), otherwise the
// cluster hostname gives it away.
func IsDSQL(connStr string) bool {
	switch strings.ToLower(os.Getenv("DB_DIALECT")) {
	case "dsql":
		return true
	case "postgres", "postgresql":
		return false
	}
	return isDSQLHost(hostOf(connStr))
}

func isDSQLHost(host string) bool {
	host = strings.ToLower(host)
	return strings.HasSuffix(host, dsqlHostSuffix) && strings.Contains(host, ".dsql")
}

// regionOf reads the region from <id>.dsql.<region>.on.aws, falling back to
// DSQL_REGION and then AWS_REGION for endpoints that do not carry it.
func regionOf(host string) string {
	if region := os.Getenv("DSQL_REGION"); region != "" {
		return region
	}
	labels := strings.Split(strings.ToLower(host), ".")
	for i, label := range labels {
		if strings.HasPrefix(label, "dsql") && i+1 < len(labels) && labels[i+1] != "on" {
			return labels[i+1]
		}
	}
	return os.Getenv("AWS_REGION")
}

func hostOf(connStr string) string {
	if parsed, err := url.Parse(connStr); err == nil && parsed.Host != "" {
		return parsed.Hostname()
	}
	// Keyword/value form: host=... port=...
	for _, field := range strings.Fields(connStr) {
		if value, ok := strings.CutPrefix(field, "host="); ok {
			return value
		}
	}
	return ""
}

// withDefaultSSLMode makes a DSQL URL verify the server certificate unless the
// operator chose otherwise: DSQL only accepts TLS, and pgx's default (prefer)
// would accept an unverified one.
func withDefaultSSLMode(connStr string) string {
	parsed, err := url.Parse(connStr)
	if err != nil || parsed.Scheme == "" {
		return connStr
	}
	query := parsed.Query()
	if query.Get("sslmode") != "" {
		return connStr
	}
	query.Set("sslmode", "verify-full")
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

// tokenSource signs DSQL auth tokens. The admin role needs the admin variant
// (dsql:DbConnectAdmin); every other role the regular one (dsql:DbConnect).
type tokenSource struct {
	host   string
	region string
	admin  bool
	creds  aws.CredentialsProvider
}

var (
	awsConfigOnce sync.Once
	awsConfigVal  aws.Config
	awsConfigErr  error
)

// loadAWSConfig reads the default credential chain once per process: the
// Lambda execution role, an ECS task role, or the local profile.
func loadAWSConfig(ctx context.Context) (aws.Config, error) {
	awsConfigOnce.Do(func() {
		awsConfigVal, awsConfigErr = awsconfig.LoadDefaultConfig(ctx)
	})
	return awsConfigVal, awsConfigErr
}

func newTokenSource(ctx context.Context, host, user string) (*tokenSource, error) {
	region := regionOf(host)
	if region == "" {
		return nil, fmt.Errorf("cannot tell the Aurora DSQL region from %q: set DSQL_REGION", host)
	}
	cfg, err := loadAWSConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS credentials for Aurora DSQL: %w", err)
	}
	return &tokenSource{host: host, region: region, admin: user == "" || user == "admin", creds: cfg.Credentials}, nil
}

func (t *tokenSource) token(ctx context.Context) (string, error) {
	expires := func(o *dsqlauth.TokenOptions) { o.ExpiresIn = tokenLifetime }
	var (
		token string
		err   error
	)
	if t.admin {
		token, err = dsqlauth.GenerateDBConnectAdminAuthToken(ctx, t.host, t.region, t.creds, expires)
	} else {
		token, err = dsqlauth.GenerateDbConnectAuthToken(ctx, t.host, t.region, t.creds, expires)
	}
	if err != nil {
		return "", fmt.Errorf("failed to sign an Aurora DSQL auth token: %w", err)
	}
	return token, nil
}

// userOf returns the user written in connStr, or "" when it names none (pgx
// would then fall back to the OS user, which never exists on DSQL).
func userOf(connStr string) string {
	if parsed, err := url.Parse(connStr); err == nil && parsed.Scheme != "" {
		if parsed.User != nil {
			return parsed.User.Username()
		}
		return parsed.Query().Get("user")
	}
	for _, field := range strings.Fields(connStr) {
		if value, ok := strings.CutPrefix(field, "user="); ok {
			return value
		}
	}
	return ""
}

// prepareDSQL fills in what a DSQL connection needs on top of the parsed URL:
// the user defaults to admin, the database to postgres (the only one a
// cluster has), and the password is replaced by a token source.
func prepareDSQL(ctx context.Context, connStr string, cfg *pgx.ConnConfig) (*tokenSource, error) {
	if userOf(connStr) == "" {
		cfg.User = "admin"
	}
	if cfg.Database == "" {
		cfg.Database = "postgres"
	}
	return newTokenSource(ctx, cfg.Host, cfg.User)
}

// ParsePoolConfig parses connStr into a pool config. On DSQL every new
// connection signs its own token, so the pool can open connections for as
// long as it runs.
func ParsePoolConfig(ctx context.Context, connStr string) (*pgxpool.Config, error) {
	dsql := IsDSQL(connStr)
	if dsql {
		connStr = withDefaultSSLMode(connStr)
	}
	cfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, err
	}
	if !dsql {
		return cfg, nil
	}
	tokens, err := prepareDSQL(ctx, connStr, cfg.ConnConfig)
	if err != nil {
		return nil, err
	}
	cfg.BeforeConnect = func(ctx context.Context, cc *pgx.ConnConfig) error {
		token, err := tokens.token(ctx)
		if err != nil {
			return err
		}
		cc.Password = token
		return nil
	}
	return cfg, nil
}

// CapPoolLifetime keeps a configured lifetime from outliving DSQL's own
// connection limit.
func CapPoolLifetime(cfg *pgxpool.Config, connStr string) {
	if !IsDSQL(connStr) {
		return
	}
	if cfg.MaxConnLifetime <= 0 || cfg.MaxConnLifetime > dsqlMaxConnLifetime {
		cfg.MaxConnLifetime = dsqlMaxConnLifetime
	}
}

// ParseConnConfig parses connStr for a single connection opened right away
// (the migration lock, the migrator). The token is signed here, so the
// config is good for tokenLifetime.
func ParseConnConfig(ctx context.Context, connStr string) (*pgx.ConnConfig, error) {
	dsql := IsDSQL(connStr)
	if dsql {
		connStr = withDefaultSSLMode(connStr)
	}
	cfg, err := pgx.ParseConfig(connStr)
	if err != nil {
		return nil, err
	}
	if !dsql {
		return cfg, nil
	}
	tokens, err := prepareDSQL(ctx, connStr, cfg)
	if err != nil {
		return nil, err
	}
	if cfg.Password, err = tokens.token(ctx); err != nil {
		return nil, err
	}
	return cfg, nil
}

// OpenStdDB opens a database/sql handle (goose needs one). On DSQL each
// connection the handle opens signs its own token.
func OpenStdDB(ctx context.Context, connStr string) (*sql.DB, error) {
	dsql := IsDSQL(connStr)
	if dsql {
		connStr = withDefaultSSLMode(connStr)
	}
	cfg, err := pgx.ParseConfig(connStr)
	if err != nil {
		return nil, err
	}
	if !dsql {
		return stdlib.OpenDB(*cfg), nil
	}
	tokens, err := prepareDSQL(ctx, connStr, cfg)
	if err != nil {
		return nil, err
	}
	db := stdlib.OpenDB(*cfg, stdlib.OptionBeforeConnect(func(ctx context.Context, cc *pgx.ConnConfig) error {
		token, err := tokens.token(ctx)
		if err != nil {
			return err
		}
		cc.Password = token
		return nil
	}))
	db.SetConnMaxLifetime(dsqlMaxConnLifetime)
	return db, nil
}
