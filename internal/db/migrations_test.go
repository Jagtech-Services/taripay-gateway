package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"
)

// testDSN returns the DSN to use for live-Postgres tests in this package:
// TARIPAY_TEST_POSTGRES_DSN if set (this sandbox has a real Postgres 17 instance at
// postgresql://taripay@127.0.0.1:5433/taripay_test — see the task brief), otherwise
// empty. Tests SKIP rather than fail when this is unset, so this package's test suite
// still runs clean in an environment with no Postgres at all — but note that in THIS
// sandbox the env var is set and these tests do run for real, not skip.
func testDSN() string {
	return os.Getenv("TARIPAY_TEST_POSTGRES_DSN")
}

// TestMigrationsExist is a basic sanity check that the embedded migration files exist
// and are non-empty, independent of any live Postgres connection.
func TestMigrationsExist(t *testing.T) {
	entries, err := os.ReadDir("migrations")
	if err != nil {
		t.Fatalf("read migrations dir: %v", err)
	}

	var sqlFiles []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			sqlFiles = append(sqlFiles, e.Name())
		}
	}
	if len(sqlFiles) == 0 {
		t.Fatal("no *.sql migration files found under migrations/ - expected at least 0001_init.up.sql/.down.sql")
	}
	for _, name := range sqlFiles {
		raw, err := os.ReadFile("migrations/" + name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if strings.TrimSpace(string(raw)) == "" {
			t.Fatalf("%s is empty", name)
		}
	}
}

// TestMigrate_UpThenDownAgainstRealPostgres is the brief's required "runs migrations up
// then down against a throwaway Postgres" test. This sandbox has a real Postgres 17
// instance reachable via TARIPAY_TEST_POSTGRES_DSN, so this actually executes against
// it — see the package's testDSN() doc comment for the skip fallback in environments
// without one.
func TestMigrate_UpThenDownAgainstRealPostgres(t *testing.T) {
	dsn := testDSN()
	if dsn == "" {
		t.Skip("SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	database, err := Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer database.Close()

	// Start from a clean slate so this test is repeatable against a persistent
	// dev/test Postgres instance, not just a throwaway one.
	if _, err := database.Pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices, ootle_poll_state CASCADE`); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}

	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	var invoicesExists bool
	if err := database.Pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'invoices')`,
	).Scan(&invoicesExists); err != nil {
		t.Fatalf("check invoices table exists: %v", err)
	}
	if !invoicesExists {
		t.Fatal("expected table \"invoices\" to exist after Migrate(), it does not")
	}

	var recordedVersion string
	if err := database.Pool.QueryRow(ctx, `SELECT version FROM schema_migrations WHERE version = $1`, "0001_init").Scan(&recordedVersion); err != nil {
		t.Fatalf("expected schema_migrations to record 0001_init: %v", err)
	}

	// Running Migrate again must be a clean no-op (the "already applied" skip path),
	// not a duplicate-table error.
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate() call error = %v, want nil (idempotent no-op)", err)
	}

	// Now the down path: MigrateDown must drop invoices and unrecord the migration.
	if err := database.MigrateDown(ctx); err != nil {
		t.Fatalf("MigrateDown() error = %v", err)
	}

	if err := database.Pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'invoices')`,
	).Scan(&invoicesExists); err != nil {
		t.Fatalf("check invoices table exists after down: %v", err)
	}
	if invoicesExists {
		t.Fatal("expected table \"invoices\" to be dropped after MigrateDown(), it still exists")
	}

	var stillRecorded bool
	if err := database.Pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, "0001_init",
	).Scan(&stillRecorded); err != nil {
		t.Fatalf("check schema_migrations after down: %v", err)
	}
	if stillRecorded {
		t.Fatal("expected 0001_init to be unrecorded from schema_migrations after MigrateDown(), it still is")
	}

	// Running MigrateDown again must be a clean no-op too (nothing left to revert).
	if err := database.MigrateDown(ctx); err != nil {
		t.Fatalf("second MigrateDown() call error = %v, want nil (idempotent no-op)", err)
	}

	// Re-apply Up so the DB is left in a known-good state for other tests in this
	// package/module that assume the schema exists (e.g. internal/invoice's tests
	// against the same TARIPAY_TEST_POSTGRES_DSN database).
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("re-apply Migrate() after down error = %v", err)
	}
}

// migrateTo applies the embedded up migrations up to and including version, as an
// older release of the gateway would have left the database.
func migrateTo(t *testing.T, ctx context.Context, database *DB, version string) {
	t.Helper()
	if _, err := database.Pool.Exec(ctx, `CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	versions, err := upVersions()
	if err != nil {
		t.Fatalf("upVersions() error = %v", err)
	}
	for _, v := range versions {
		if v > version {
			break
		}
		sql, err := migrationFS.ReadFile("migrations/" + v + ".up.sql")
		if err != nil {
			t.Fatalf("read %s: %v", v, err)
		}
		if _, err := database.Pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply %s: %v", v, err)
		}
		if _, err := database.Pool.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, v); err != nil {
			t.Fatalf("record %s: %v", v, err)
		}
	}
}

// On a database upgraded from a release that kept the start of the last counted
// Ootle poll in memory only, migration 0009 stores when the oldest open Ootle
// invoice was created: no payment to an open Ootle invoice can predate it, so the
// first poll after the upgrade does not date a payment made during the upgrade
// downtime, before its invoice's deadline, as late. Closed Ootle invoices and
// layer-1 invoices do not count. A fresh database, or one with no open Ootle
// invoice, gets no row.
func TestMigrate_0009SeedsTheOotlePollStartFromOpenOotleInvoices(t *testing.T) {
	dsn := testDSN()
	if dsn == "" {
		t.Skip("SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	database, err := Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(database.Close) // after the cleanup below, which uses it
	reset := func() {
		t.Helper()
		if _, err := database.Pool.Exec(context.Background(), `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices, ootle_poll_state CASCADE`); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
	}
	rows := func() (int, *time.Time) {
		t.Helper()
		var n int
		var at *time.Time
		if err := database.Pool.QueryRow(ctx, `SELECT count(*), max(last_counted_started_at) FROM ootle_poll_state`).Scan(&n, &at); err != nil {
			t.Fatalf("read ootle_poll_state: %v", err)
		}
		return n, at
	}
	insert := func(name, chain, status string, created time.Duration) time.Time {
		t.Helper()
		var at time.Time
		if err := database.Pool.QueryRow(ctx, `
			INSERT INTO invoices (id, payment_id, order_ref, amount_utari, address, status, created_at, expires_at, chain)
			VALUES (gen_random_uuid(), gen_random_uuid()::text, $1, 1000, 'addr-' || $1, $2, now() + $3::interval, now() + $3::interval + interval '30 minutes', $4)
			RETURNING created_at`, name, status, created.String(), chain).Scan(&at); err != nil {
			t.Fatalf("insert %s: %v", name, err)
		}
		return at
	}
	t.Cleanup(func() {
		// Leave the schema in place for the other packages' tests.
		reset()
		if err := database.Migrate(context.Background()); err != nil {
			t.Errorf("re-apply Migrate() error = %v", err)
		}
	})

	t.Run("upgrade with open Ootle invoices", func(t *testing.T) {
		reset()
		migrateTo(t, ctx, database, "0007_invoice_chain")
		insert("ootle-expired", "ootle", "expired", -3*time.Hour)
		insert("l1-open", "l1", "pending", -2*time.Hour)
		insert("ootle-confirmed", "ootle", "confirmed", -90*time.Minute)
		oldest := insert("ootle-open-old", "ootle", "pending", -20*time.Minute)
		insert("ootle-seen", "ootle", "seen", -10*time.Minute)
		if err := database.Migrate(ctx); err != nil {
			t.Fatalf("Migrate() from 0007 error = %v", err)
		}
		n, at := rows()
		if n != 1 || at == nil || !at.Equal(oldest) {
			t.Fatalf("ootle_poll_state after the upgrade: %d row(s), %v; want one, %v (the oldest open Ootle invoice's created_at)", n, at, oldest)
		}
	})
	t.Run("upgrade with no open Ootle invoice", func(t *testing.T) {
		reset()
		migrateTo(t, ctx, database, "0007_invoice_chain")
		insert("ootle-expired", "ootle", "expired", -3*time.Hour)
		insert("l1-open", "l1", "pending", -2*time.Hour)
		if err := database.Migrate(ctx); err != nil {
			t.Fatalf("Migrate() from 0007 error = %v", err)
		}
		if n, at := rows(); n != 0 {
			t.Fatalf("ootle_poll_state: %d row(s) (%v), want none", n, at)
		}
	})
	t.Run("fresh database", func(t *testing.T) {
		reset()
		if err := database.Migrate(ctx); err != nil {
			t.Fatalf("Migrate() error = %v", err)
		}
		if n, at := rows(); n != 0 {
			t.Fatalf("ootle_poll_state: %d row(s) (%v), want none", n, at)
		}
	})
}

// On a database upgraded from a release that stored each webhook's callback URL
// whole, migration 0011 replaces it with a fingerprint the operator can check the
// old URL against (printf %s "$URL" | sha256sum | cut -c1-8). Nothing of the URL
// itself, which may carry the store's credential, is left.
func TestMigrate_0011ScrubsStoredCallbackURLs(t *testing.T) {
	dsn := testDSN()
	if dsn == "" {
		t.Skip("SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	database, err := Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(database.Close)
	reset := func() {
		if _, err := database.Pool.Exec(context.Background(), `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices, ootle_poll_state CASCADE`); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
	}
	t.Cleanup(func() {
		reset()
		if err := database.Migrate(context.Background()); err != nil {
			t.Errorf("re-apply Migrate() error = %v", err)
		}
	})
	reset()
	migrateTo(t, ctx, database, "0010_invoice_ootle_resource")

	const callbackURL = "https://hook-user:hook-pass@shop.example/wc-api/path-token?key=query-token"
	const described = "https://shop.example (sha256:0123abcd)"
	if _, err := database.Pool.Exec(ctx, `
		INSERT INTO invoices (id, payment_id, order_ref, amount_utari, address, status, created_at, expires_at)
		VALUES ('00000000-0000-0000-0000-000000000001', 'pid', 'order', 1000, 'addr', 'pending', now(), now() + interval '30 minutes')`); err != nil {
		t.Fatalf("insert invoice: %v", err)
	}
	for i, u := range []string{callbackURL, callbackURL, described, ""} {
		if _, err := database.Pool.Exec(ctx, `
			INSERT INTO webhook_deliveries (id, invoice_id, callback_url, payload, status, attempts, created_at)
			VALUES (gen_random_uuid(), '00000000-0000-0000-0000-000000000001', $1, '{}'::jsonb, 'pending', $2, now())`, u, i); err != nil {
			t.Fatalf("insert delivery: %v", err)
		}
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() from 0010 error = %v", err)
	}
	rows, err := database.Pool.Query(ctx, `SELECT callback_url FROM webhook_deliveries ORDER BY attempts`)
	if err != nil {
		t.Fatalf("read deliveries: %v", err)
	}
	var got []string
	for rows.Next() {
		var u string
		if err := rows.Scan(&u); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, u)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	// The fingerprint is printf %s "$callbackURL" | sha256sum | cut -c1-8, as
	// internal/safeurl.Fingerprint computes it (not imported here: package db
	// does not depend on it).
	sum := sha256.Sum256([]byte(callbackURL))
	scrubbed := "(queued before migration 0011; sha256:" + hex.EncodeToString(sum[:4]) + ")"
	want := []string{scrubbed, scrubbed, described, ""}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("callback_url after migration 0011 = %q, want %q", got, want)
	}

	// 0011's down migration has nothing to undo, and runs.
	if err := database.MigrateDown(ctx); err != nil {
		t.Fatalf("MigrateDown() error = %v", err)
	}
}
