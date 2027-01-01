package dbconn

import (
	"strings"
	"testing"
)

func TestIsDSQL(t *testing.T) {
	cases := []struct {
		dialect string
		connStr string
		want    bool
	}{
		{"", "postgres://admin@abcdefghijklmnopqrstuvwxyz.dsql.us-east-1.on.aws:5432/postgres", true},
		{"", "postgres://ABC.DSQL.EU-WEST-3.ON.AWS/postgres", true},
		{"", "host=abc.dsql.us-east-1.on.aws user=admin", true},
		{"", "postgres://postgres:postgres@localhost:5432/xprem?sslmode=disable", false},
		{"", "postgres://user@mydb.cluster-xyz.us-east-1.rds.amazonaws.com/db", false},
		{"", "postgres://user@lambda-url.on.aws/db", false},
		{"dsql", "postgres://admin@vpce-123.example.internal/postgres", true},
		{"postgres", "postgres://admin@abc.dsql.us-east-1.on.aws/postgres", false},
	}
	for _, tc := range cases {
		t.Setenv("DB_DIALECT", tc.dialect)
		if got := IsDSQL(tc.connStr); got != tc.want {
			t.Errorf("IsDSQL(%q) with DB_DIALECT=%q = %v, want %v", tc.connStr, tc.dialect, got, tc.want)
		}
	}
}

func TestRegionOf(t *testing.T) {
	t.Setenv("DSQL_REGION", "")
	t.Setenv("AWS_REGION", "ap-south-1")
	if got := regionOf("abc.dsql.eu-west-3.on.aws"); got != "eu-west-3" {
		t.Errorf("region from host = %q", got)
	}
	if got := regionOf("vpce-1.example.internal"); got != "ap-south-1" {
		t.Errorf("region fallback = %q", got)
	}
	t.Setenv("DSQL_REGION", "us-west-2")
	if got := regionOf("abc.dsql.eu-west-3.on.aws"); got != "us-west-2" {
		t.Errorf("DSQL_REGION override = %q", got)
	}
}

func TestWithDefaultSSLMode(t *testing.T) {
	got := withDefaultSSLMode("postgres://admin@abc.dsql.us-east-1.on.aws/postgres")
	if !strings.Contains(got, "sslmode=verify-full") {
		t.Errorf("expected verify-full, got %q", got)
	}
	kept := withDefaultSSLMode("postgres://admin@abc.dsql.us-east-1.on.aws/postgres?sslmode=require")
	if !strings.Contains(kept, "sslmode=require") || strings.Contains(kept, "verify-full") {
		t.Errorf("explicit sslmode overridden: %q", kept)
	}
}

func TestUserOf(t *testing.T) {
	cases := map[string]string{
		"postgres://abc.dsql.us-east-1.on.aws/postgres":             "",
		"postgres://app_rw@abc.dsql.us-east-1.on.aws/postgres":      "app_rw",
		"postgres://abc.dsql.us-east-1.on.aws/postgres?user=bob":    "bob",
		"host=abc.dsql.us-east-1.on.aws user=carol dbname=postgres": "carol",
	}
	for connStr, want := range cases {
		if got := userOf(connStr); got != want {
			t.Errorf("userOf(%q) = %q, want %q", connStr, got, want)
		}
	}
}
