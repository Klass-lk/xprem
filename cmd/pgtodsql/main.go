// Command pgtodsql copies a Postgres control plane into an Aurora DSQL cluster
// whose schema is already migrated (cmd/migrate), then compares every row.
//
//	SOURCE_DB_URL=postgres://... DB_URL=postgres://admin@<cluster>.dsql.<region>.on.aws:5432/postgres \
//	  go run ./cmd/pgtodsql           # plan: counts only, writes nothing
//	  go run ./cmd/pgtodsql -apply    # copy, advance the id sequences, verify
//
// The source is read in one read-only snapshot and is never written. On the
// target, rows are upserted by primary key and never deleted, so the command
// can run again to catch up; rows only the target has are reported. Stop the
// servers writing to the source before the final run.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"xprem/internal/database"
	"xprem/internal/database/dbconn"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Well inside DSQL's limits of 3,000 rows and 10 MiB per transaction.
const (
	batchRows  = 500
	batchBytes = 4 << 20
)

// skipped tables belong to one database: its migration history, its job queue
// and its leases.
func skipped(table string) bool {
	switch table {
	case "goose_db_version", "background_jobs", "background_job_schedules", "distributed_locks":
		return true
	}
	return strings.HasPrefix(table, "river_")
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type column struct {
	name, typ string
	identity  bool
}

type table struct {
	name   string
	cols   []column // the target's columns, in order
	source map[string]string
	pk     []string
}

func ident(name string) string { return pgx.Identifier{name}.Sanitize() }

func idents(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = ident(name)
	}
	return strings.Join(quoted, ", ")
}

func (t table) names() []string {
	names := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i] = c.name
	}
	return names
}

// selectSQL reads every column as text in a form that does not depend on the
// session's settings. An array column becomes the JSONB the target stores.
func (t table) selectSQL(types map[string]string) string {
	exprs := make([]string, len(t.cols))
	for i, c := range t.cols {
		name, typ := ident(c.name), types[c.name]
		switch {
		case strings.HasSuffix(typ, "[]") && c.typ == "jsonb":
			exprs[i] = "to_jsonb(" + name + ")::text"
		case typ == "timestamp with time zone":
			exprs[i] = "to_char(" + name + " AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') || '+00'"
		default:
			exprs[i] = name + "::text"
		}
	}
	return "SELECT " + strings.Join(exprs, ", ") + " FROM public." + ident(t.name) + " ORDER BY " + idents(t.pk)
}

func (t table) upsertSQL(rows int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO public.%s (%s) VALUES ", ident(t.name), idents(t.names()))
	n := 0
	for r := range rows {
		if r > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('(')
		for i, c := range t.cols {
			if i > 0 {
				b.WriteString(", ")
			}
			n++
			fmt.Fprintf(&b, "$%d::text::%s", n, c.typ)
		}
		b.WriteByte(')')
	}
	inPK := map[string]bool{}
	for _, name := range t.pk {
		inPK[name] = true
	}
	var sets []string
	for _, c := range t.cols {
		if !inPK[c.name] {
			sets = append(sets, ident(c.name)+" = EXCLUDED."+ident(c.name))
		}
	}
	fmt.Fprintf(&b, " ON CONFLICT (%s) DO ", idents(t.pk))
	if len(sets) == 0 {
		b.WriteString("NOTHING")
	} else {
		b.WriteString("UPDATE SET " + strings.Join(sets, ", "))
	}
	return b.String()
}

type row []*string

func (r row) size() (n int) {
	for _, v := range r {
		if v != nil {
			n += len(*v)
		}
	}
	return n
}

func (r row) hash() [32]byte {
	h := sha256.New()
	for _, v := range r {
		if v == nil {
			h.Write([]byte("N;"))
		} else {
			fmt.Fprintf(h, "%d:%s;", len(*v), *v)
		}
	}
	return [32]byte(h.Sum(nil))
}

func (t table) key(r row) string {
	var parts []string
	for _, name := range t.pk {
		for i, c := range t.cols {
			if c.name == name && r[i] != nil {
				parts = append(parts, *r[i])
			}
		}
	}
	return strings.Join(parts, "\x00")
}

func readRows(ctx context.Context, db querier, sql string, width int) ([]row, error) {
	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []row
	for rows.Next() {
		r := make(row, width)
		dest := make([]any, width)
		for i := range r {
			dest[i] = &r[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// loadColumns maps each public table to its columns.
func loadColumns(ctx context.Context, db querier) (map[string][]column, error) {
	rows, err := db.Query(ctx, `SELECT c.relname::text, a.attname::text, format_type(a.atttypid, a.atttypmod), a.attidentity <> ''
		FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY c.relname, a.attnum`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]column{}
	for rows.Next() {
		var name string
		var c column
		if err := rows.Scan(&name, &c.name, &c.typ, &c.identity); err != nil {
			return nil, err
		}
		out[name] = append(out[name], c)
	}
	return out, rows.Err()
}

func loadPairs(ctx context.Context, db querier, sql string) (map[string][]string, error) {
	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var a, b string
		if err := rows.Scan(&a, &b); err != nil {
			return nil, err
		}
		out[a] = append(out[a], b)
	}
	return out, rows.Err()
}

// planTables matches the two schemas and orders the tables parents first. It
// refuses to go on when data on the source has nowhere to go.
func planTables(ctx context.Context, src, dst querier) ([]table, error) {
	srcCols, err := loadColumns(ctx, src)
	if err != nil {
		return nil, fmt.Errorf("reading the source schema: %w", err)
	}
	dstCols, err := loadColumns(ctx, dst)
	if err != nil {
		return nil, fmt.Errorf("reading the target schema: %w", err)
	}
	pks, err := loadPairs(ctx, dst, `SELECT c.relname::text, a.attname::text
		FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY (i.indkey)
		WHERE n.nspname = 'public' AND i.indisprimary AND a.attnum IN (
			SELECT unnest(k.conkey) FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'p')
		ORDER BY c.relname, a.attnum`)
	if err != nil {
		return nil, fmt.Errorf("reading the primary keys: %w", err)
	}
	parents, err := loadPairs(ctx, dst, `SELECT c.relname::text, p.relname::text
		FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_class p ON p.oid = k.confrelid
		WHERE k.contype = 'f' AND k.conrelid <> k.confrelid`)
	if err != nil {
		return nil, fmt.Errorf("reading the foreign keys: %w", err)
	}

	var names []string
	for name := range srcCols {
		if !skipped(name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var ordered []table
	state := map[string]int{}
	var visit func(name string) error
	visit = func(name string) error {
		if state[name] == 2 {
			return nil
		}
		if state[name] == 1 {
			return fmt.Errorf("foreign keys form a cycle through %s", name)
		}
		state[name] = 1
		for _, parent := range parents[name] {
			if err := visit(parent); err != nil {
				return err
			}
		}
		state[name] = 2
		t := table{name: name, cols: dstCols[name], pk: pks[name], source: map[string]string{}}
		if len(t.cols) == 0 || len(t.pk) == 0 {
			return fmt.Errorf("table %s has no counterpart with a primary key on the target", name)
		}
		for _, c := range srcCols[name] {
			t.source[c.name] = c.typ
		}
		if len(t.source) != len(t.cols) {
			return fmt.Errorf("table %s: the source has %d columns, the target %d", name, len(t.source), len(t.cols))
		}
		for _, c := range t.cols {
			if t.source[c.name] == "" {
				return fmt.Errorf("column %s.%s is missing on the source", name, c.name)
			}
		}
		ordered = append(ordered, t)
		return nil
	}
	for _, name := range names {
		if err := visit(name); err != nil {
			return nil, err
		}
	}
	return ordered, nil
}

func copyRows(ctx context.Context, dst database.RetryingPool, t table, rows []row) error {
	for len(rows) > 0 {
		n, size := 0, 0
		for n < len(rows) && n < batchRows {
			size += rows[n].size()
			if n > 0 && size > batchBytes {
				break
			}
			n++
		}
		args := make([]any, 0, n*len(t.cols))
		for _, r := range rows[:n] {
			for _, v := range r {
				args = append(args, v)
			}
		}
		if _, err := dst.Exec(ctx, t.upsertSQL(n), args...); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// sequencePosition is the last id a column's sequence gave out (0 if none).
func sequencePosition(ctx context.Context, db querier, table, col string) (string, int64, error) {
	var seq *string
	if err := db.QueryRow(ctx, fmt.Sprintf("SELECT pg_get_serial_sequence('public.%s', '%s')", table, col)).Scan(&seq); err != nil {
		return "", 0, err
	}
	if seq == nil {
		return "", 0, nil
	}
	var last int64
	var called bool
	if err := db.QueryRow(ctx, "SELECT last_value, is_called FROM "+*seq).Scan(&last, &called); err != nil {
		return "", 0, err
	}
	if !called {
		last--
	}
	return *seq, last, nil
}

// advanceSequence moves an identity column past every id the source gave out:
// copied rows carry their own ids, which does not move the sequence, and the
// next insert would collide with one of them.
func advanceSequence(ctx context.Context, src querier, dst database.RetryingPool, t table, col string) error {
	_, want, err := sequencePosition(ctx, src, t.name, col)
	if err != nil {
		return err
	}
	var maxID int64
	if err := dst.QueryRow(ctx, fmt.Sprintf("SELECT COALESCE(max(%s), 0) FROM public.%s", ident(col), ident(t.name))).Scan(&maxID); err != nil {
		return err
	}
	want = max(want, maxID)
	seq, have, err := sequencePosition(ctx, dst, t.name, col)
	if err != nil {
		return err
	}
	if seq == "" {
		return errors.New("no sequence on the target")
	}
	if have >= want {
		return nil
	}
	if _, err := dst.Exec(ctx, fmt.Sprintf("ALTER TABLE public.%s ALTER COLUMN %s RESTART WITH %d", ident(t.name), ident(col), want+1)); err != nil {
		return err
	}
	log.Printf("  %s.%s: next id %d", t.name, col, want+1)
	return nil
}

type diff struct{ missing, different, extra int }

func compare(t table, src, dst []row) diff {
	hashes := make(map[string][32]byte, len(dst))
	for _, r := range dst {
		hashes[t.key(r)] = r.hash()
	}
	var d diff
	for _, r := range src {
		key := t.key(r)
		got, ok := hashes[key]
		switch {
		case !ok:
			d.missing++
		case got != r.hash():
			d.different++
		}
		delete(hashes, key)
	}
	d.extra = len(hashes)
	return d
}

func run(ctx context.Context, apply, replaceInstance bool) error {
	srcURL, dstURL := os.Getenv("SOURCE_DB_URL"), os.Getenv("DB_URL")
	if srcURL == "" || dstURL == "" {
		return errors.New("set SOURCE_DB_URL (Postgres) and DB_URL (Aurora DSQL)")
	}
	if dbconn.IsDSQL(srcURL) || !dbconn.IsDSQL(dstURL) {
		return errors.New("SOURCE_DB_URL must be Postgres and DB_URL Aurora DSQL")
	}

	srcCfg, err := pgx.ParseConfig(srcURL)
	if err != nil {
		return errors.New("SOURCE_DB_URL does not parse")
	}
	// Works through a transaction-mode pooler, where prepared statements may not.
	srcCfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, srcCfg)
	if err != nil {
		return fmt.Errorf("connecting to the source: %w", err)
	}
	defer conn.Close(ctx)
	src, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer func() { _ = src.Rollback(ctx) }()

	dstCfg, err := dbconn.ParsePoolConfig(ctx, dstURL)
	if err != nil {
		return err
	}
	dbconn.CapPoolLifetime(dstCfg, dstURL)
	pool, err := pgxpool.NewWithConfig(ctx, dstCfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	dst := database.RetryingPool{Pool: pool}

	tables, err := planTables(ctx, src, dst)
	if err != nil {
		return err
	}
	failed := false
	for _, t := range tables {
		dstTypes := map[string]string{}
		for _, c := range t.cols {
			dstTypes[c.name] = c.typ
		}
		srcRows, err := readRows(ctx, src, t.selectSQL(t.source), len(t.cols))
		if err != nil {
			return fmt.Errorf("reading %s: %w", t.name, err)
		}
		dstRows, err := readRows(ctx, dst, t.selectSQL(dstTypes), len(t.cols))
		if err != nil {
			return fmt.Errorf("reading %s on the target: %w", t.name, err)
		}
		before := compare(t, srcRows, dstRows)
		// The instance id is permanent, so an existing one is only replaced on request.
		keep := t.name == "server_instance" && before.different > 0 && !replaceInstance
		if !apply || keep {
			log.Printf("%-28s source=%d target=%d to_insert=%d to_update=%d only_on_target=%d", t.name, len(srcRows), len(dstRows), before.missing, before.different, before.extra)
			if keep {
				log.Printf("  server_instance differs and is kept; pass -replace-server-instance to take the source's id")
			}
			continue
		}
		if before.missing+before.different > 0 {
			if err := copyRows(ctx, dst, t, srcRows); err != nil {
				return fmt.Errorf("copying %s: %w", t.name, err)
			}
		}
		for _, c := range t.cols {
			if c.identity {
				if err := advanceSequence(ctx, src, dst, t, c.name); err != nil {
					return fmt.Errorf("advancing %s.%s: %w", t.name, c.name, err)
				}
			}
		}
		if dstRows, err = readRows(ctx, dst, t.selectSQL(dstTypes), len(t.cols)); err != nil {
			return fmt.Errorf("verifying %s: %w", t.name, err)
		}
		after := compare(t, srcRows, dstRows)
		status := "OK"
		if after.missing+after.different > 0 {
			status, failed = "MISMATCH", true
		}
		log.Printf("%-28s source=%d target=%d missing=%d different=%d only_on_target=%d %s", t.name, len(srcRows), len(dstRows), after.missing, after.different, after.extra, status)
	}
	if failed {
		return errors.New("the target does not match the source")
	}
	return nil
}

func main() {
	log.SetFlags(0)
	apply := flag.Bool("apply", false, "write to the target (default: show what would be copied)")
	replaceInstance := flag.Bool("replace-server-instance", false, "overwrite the target's server_instance id with the source's")
	flag.Parse()
	if err := run(context.Background(), *apply, *replaceInstance); err != nil {
		log.Fatalf("pgtodsql: %v", err)
	}
}
