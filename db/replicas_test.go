package db_test

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"

	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/postgres"
)

// replicated opens a connection whose writer is the MySQL server and whose
// read replica is the MariaDB server. Each server's dbtest_servers table
// holds its own name, so a read shows which one answered.
func replicated(t *testing.T, sticky config.Sticky) *db.DB {
	t.Helper()

	writerURL, readerURL := os.Getenv("LARAVEL_TEST_MYSQL_URL"), os.Getenv("LARAVEL_TEST_MARIADB_URL")
	if writerURL == "" || readerURL == "" {
		t.Skip("LARAVEL_TEST_MYSQL_URL and LARAVEL_TEST_MARIADB_URL name the writer and the replica")
	}
	reader, err := url.Parse(readerURL)
	if err != nil {
		t.Fatal(err)
	}
	for name, u := range map[string]string{"writer": writerURL, "replica": readerURL} {
		server := open(t, u)
		ctx := t.Context()
		for _, statement := range []string{"drop table if exists dbtest_servers", "create table dbtest_servers (name varchar(20))"} {
			if _, err := server.Exec(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Table("dbtest_servers").On(server).Insert(ctx, db.Values{"name": name}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = server.Exec(context.Background(), "drop table if exists dbtest_servers") })
	}

	conn, err := db.Open(db.Config{URL: writerURL, ReadHosts: []string{reader.Host}, Sticky: sticky}, drivers...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

func server(t *testing.T, ctx context.Context, conn *db.DB) string {
	t.Helper()

	names, err := db.Table("dbtest_servers").On(conn).Pluck[string](ctx, "name")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) == 0 {
		t.Fatal("dbtest_servers is empty")
	}

	return names[0]
}

func TestReadsGoToTheReplicaAndWritesToTheWriter(t *testing.T) {
	conn := replicated(t, config.NeverSticky)
	ctx := db.TrackWrites(t.Context())

	if got := server(t, ctx, conn); got != "replica" {
		t.Errorf("a select ran on the %s, want the replica", got)
	}
	if _, err := db.Table("dbtest_servers").On(conn).Update(ctx, db.Values{"name": "written"}); err != nil {
		t.Fatal(err)
	}
	if got := server(t, ctx, conn); got != "replica" {
		t.Errorf("with NeverSticky, a select after a write ran on the %s, want the replica", got)
	}
	if got := server(t, ctx, conn.Writer()); got != "written" {
		t.Errorf("Writer() read %q, want the writer's updated row", got)
	}
	if got := server(t, ctx, db.From(db.Writer(conn.Context(ctx)))); got != "written" {
		t.Errorf("db.Writer(ctx) read %q, want the writer's updated row", got)
	}

	err := db.Transaction(conn.Context(ctx), func(ctx context.Context) error {
		if got := server(t, ctx, db.From(ctx)); got != "written" {
			t.Errorf("a select in a transaction read %q, want the writer's row", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	locks := map[string]*db.Query{
		"LockForUpdate": db.Table("dbtest_servers").On(conn).LockForUpdate(),
		"SharedLock":    db.Table("dbtest_servers").On(conn).SharedLock(),
		"SkipLocked":    db.Table("dbtest_servers").On(conn).SkipLocked(),
		"NoWait":        db.Table("dbtest_servers").On(conn).SharedLock().NoWait(),
	}
	for name, locked := range locks {
		names, err := locked.Pluck[string](ctx, "name")
		if err != nil || len(names) != 1 || names[0] != "written" {
			t.Errorf("%s outside a transaction read %v (%v), want the writer's row", name, names, err)
		}
		maxName, err := locked.Max[string](ctx, "name")
		if err != nil || maxName != "written" {
			t.Errorf("%s Max outside a transaction read %q (%v), want the writer's row", name, maxName, err)
		}
	}
	if name, err := conn.SelectOne[string](ctx, "with servers as (select name from dbtest_servers) select name from servers"); err != nil || name != "written" {
		t.Errorf("a with query read %q (%v), want the writer's row, since a with clause may write", name, err)
	}

	if got := server(t, db.ReadFromWriter(t.Context()), conn); got != "written" {
		t.Errorf("after ReadFromWriter, a select read %q, want the writer's row", got)
	}
}

func TestStickyReadsUseTheWriterAfterAWriteInTheSameContext(t *testing.T) {
	conn := replicated(t, config.StickyAfterWrites)
	request, other := db.TrackWrites(t.Context()), db.TrackWrites(t.Context())

	if got := server(t, request, conn); got != "replica" {
		t.Errorf("before a write, a select ran on the %s, want the replica", got)
	}
	if _, err := db.Table("dbtest_servers").On(conn).Update(request, db.Values{"name": "written"}); err != nil {
		t.Fatal(err)
	}
	if got := server(t, request, conn); got != "written" {
		t.Errorf("after a write, a select read %q, want the writer's row", got)
	}
	if got := server(t, other, conn); got != "replica" {
		t.Errorf("another request's select ran on the %s, want the replica", got)
	}
	if got := server(t, t.Context(), conn); got != "replica" {
		t.Errorf("a select without a tracked context ran on the %s, want the replica", got)
	}

	transaction := db.TrackWrites(t.Context())
	err := db.Transaction(conn.Context(transaction), func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if got := server(t, transaction, conn); got != "written" {
		t.Errorf("after a transaction, a select read %q, want the writer's row", got)
	}
}

// recordingDriver opens connections with postgres.Driver and records the URL
// of each.
type recordingDriver struct {
	db.Driver
	urls *[]string
}

func (d recordingDriver) Open(cfg db.Config) (*sql.DB, db.Dialect, error) {
	*d.urls = append(*d.urls, cfg.URL)
	return d.Driver.Open(cfg)
}

func TestReadHostsWithoutAPortKeepTheURLsPort(t *testing.T) {
	var urls []string
	conn, err := db.Open(db.Config{
		URL:       "postgres://app@primary:6432/app",
		ReadHosts: []string{"replica-1", "replica-2:7432", "[::1]", "postgres://reader@replica-3/app"},
	}, recordingDriver{postgres.Driver, &urls})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	want := []string{
		"postgres://app@primary:6432/app",
		// The writer's URL opens Apart's pool too.
		"postgres://app@primary:6432/app",
		"postgres://app@replica-1:6432/app",
		"postgres://app@replica-2:7432/app",
		"postgres://app@[::1]:6432/app",
		"postgres://reader@replica-3/app",
	}
	if !slices.Equal(urls, want) {
		t.Errorf("opened %q, want %q", urls, want)
	}
}

func TestReadHostsNeedAServersURL(t *testing.T) {
	_, err := db.Open(db.Config{URL: "sqlite::memory:", ReadHosts: []string{"replica-1"}}, drivers...)
	if err == nil {
		t.Error("read hosts on SQLite opened, want an error")
	}
}

// endpoints returns the URLs of three databases on each PostgreSQL and MySQL
// server: base, writer, and replica. Each database's dbtest_servers table
// holds its own name, so a read shows which one answered.
func endpoints(t *testing.T) map[string]map[string]string {
	t.Helper()

	servers := map[string]map[string]string{}
	for name, env := range map[string]string{"postgres": "LARAVEL_TEST_POSTGRES_URL", "mysql": "LARAVEL_TEST_MYSQL_URL"} {
		u, err := url.Parse(os.Getenv(env))
		if err != nil || u.Host == "" {
			continue
		}
		servers[name] = map[string]string{}
		for _, database := range []string{"base", "writer", "replica"} {
			endpoint := *u
			endpoint.Path = "/dbtest_" + database
			servers[name][database] = endpoint.String()
			cfg := db.Config{URL: endpoint.String()}
			conn := open(t, cfg.URL)
			ctx := t.Context()
			if _, err := conn.Exec(ctx, "select 1"); db.FailureOf(err) == db.MissingDatabase {
				if err := db.CreateDatabase(ctx, cfg, drivers...); err != nil {
					t.Fatal(err)
				}
			}
			for _, statement := range []string{"drop table if exists dbtest_servers", "create table dbtest_servers (name varchar(20))"} {
				if _, err := conn.Exec(ctx, statement); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Table("dbtest_servers").On(conn).Insert(ctx, db.Values{"name": database}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if len(servers) == 0 {
		t.Skip("LARAVEL_TEST_POSTGRES_URL or LARAVEL_TEST_MYSQL_URL names a server")
	}

	return servers
}

func host(t *testing.T, rawURL string) string {
	t.Helper()

	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}

	return u.Host
}

func TestAWriteURLTakesWritesWhileHostReplicasKeepTheBaseURL(t *testing.T) {
	for name, urls := range endpoints(t) {
		t.Run(name, func(t *testing.T) {
			conn, err := db.Open(db.Config{URL: urls["base"], WriteURL: urls["writer"], ReadHosts: []string{host(t, urls["base"])}}, drivers...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			ctx := db.TrackWrites(t.Context())

			if got := server(t, ctx, conn); got != "base" {
				t.Errorf("a host replica read from %s, want the base URL's database", got)
			}
			if got := server(t, ctx, conn.Writer()); got != "writer" {
				t.Errorf("Writer() read from %s, want the write URL's database", got)
			}
			err = db.Transaction(conn.Context(ctx), func(ctx context.Context) error {
				if got := server(t, ctx, db.From(ctx)); got != "writer" {
					t.Errorf("a transaction read from %s, want the write URL's database", got)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}

			sticky := db.TrackWrites(t.Context())
			if _, err := db.Table("dbtest_servers").On(conn).Update(sticky, db.Values{"name": "written"}); err != nil {
				t.Fatal(err)
			}
			if got := server(t, sticky, conn); got != "written" {
				t.Errorf("a sticky read after a write read %q, want the write URL's updated row", got)
			}
			if name == "postgres" {
				returning := db.TrackWrites(t.Context())
				if _, err := db.Table("dbtest_servers").On(conn.Writer()).UpdateReturning[[]string](returning, db.Values{"name": "returned"}); err != nil {
					t.Fatal(err)
				}
				if got := server(t, returning, conn); got != "returned" {
					t.Errorf("a sticky read after a returning write through Writer() read %q, want the write URL's updated row", got)
				}
			}
			if got := server(t, t.Context(), open(t, urls["base"])); got != "base" {
				t.Errorf("the write changed the base URL's database to %q, want it unchanged", got)
			}
		})
	}
}

func TestReadHostsMayBeFullURLsMixedWithHosts(t *testing.T) {
	for name, urls := range endpoints(t) {
		t.Run(name, func(t *testing.T) {
			conn, err := db.Open(db.Config{URL: urls["base"], ReadHosts: []string{urls["replica"], host(t, urls["base"])}}, drivers...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })

			read := map[string]bool{}
			for range 64 {
				read[server(t, t.Context(), conn)] = true
			}
			if !read["replica"] || !read["base"] || len(read) != 2 {
				t.Errorf("selects read from %v, want the full URL's replica and the host's base database", read)
			}
			if got := server(t, t.Context(), conn.Writer()); got != "base" {
				t.Errorf("without a write URL, Writer() read from %s, want the base URL's database", got)
			}
		})
	}
}

func TestEndpointErrorsHideTheirPasswords(t *testing.T) {
	cases := map[string]db.Config{
		"a write URL of another driver":    {URL: "postgres://app@primary/app", WriteURL: "mysql://app:hunter2@primary/app"},
		"a replica URL of another driver":  {URL: "postgres://app@primary/app", ReadHosts: []string{"mysql://reader:hunter2@replica/app"}},
		"a write URL the driver rejects":   {URL: "postgres://app@primary/app", WriteURL: "postgres://app:hunter2@primary:port/app"},
		"a replica URL the driver rejects": {URL: "mysql://app@primary/app", ReadHosts: []string{"mysql://reader:hunter2@replica/app?tls=nope"}},
	}
	for name, cfg := range cases {
		_, err := db.Open(cfg, drivers...)
		if err == nil {
			t.Errorf("%s opened, want an error", name)
			continue
		}
		if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: the error %q shows the password", name, err)
		}
	}
}

func TestMigratorAndSchemaReadFromTheWriter(t *testing.T) {
	for name, urls := range endpoints(t) {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			writer := open(t, urls["writer"])
			replica := open(t, urls["replica"])
			for _, server := range []*db.DB{writer, replica} {
				if err := server.Schema().DropIfExists(ctx, "dbtest_migrated_items"); err != nil {
					t.Fatal(err)
				}
				if err := server.Schema().DropIfExists(ctx, "migrations"); err != nil {
					t.Fatal(err)
				}
			}

			conn, err := db.Open(db.Config{
				URL:       urls["base"],
				WriteURL:  urls["writer"],
				ReadHosts: []string{urls["replica"]},
			}, drivers...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = writer.Schema().DropIfExists(context.Background(), "dbtest_migrated_items")
				_ = writer.Schema().DropIfExists(context.Background(), "migrations")
				_ = conn.Close()
			})

			migrator := db.Migrator{
				DB: conn,
				Migrations: []db.Migration{{
					Name: "2026_11_27_000001_create_dbtest_migrated_items",
					Run: func(ctx context.Context) error {
						return db.From(ctx).Schema().Create(ctx, "dbtest_migrated_items", func(table *db.Blueprint) {
							table.ID()
						})
					},
				}},
			}

			ran, err := migrator.Migrate(ctx)
			if err != nil || ran != 1 {
				t.Fatalf("Migrate = %d, %v; want 1, nil", ran, err)
			}
			has, err := conn.Schema().HasTable(ctx, "dbtest_migrated_items")
			if err != nil || !has {
				t.Fatalf("Schema().HasTable on writer = %v, %v; want true, nil", has, err)
			}
			statuses, err := migrator.Status(ctx)
			if err != nil || len(statuses) != 1 || statuses[0].Batch != 1 {
				t.Fatalf("Status = %+v, %v; want 1 ran migration in batch 1", statuses, err)
			}
			ran, err = migrator.Fresh(ctx)
			if err != nil || ran != 1 {
				t.Fatalf("Fresh = %d, %v; want 1, nil", ran, err)
			}
		})
	}
}

func TestWriterHelperUsesContextConnection(t *testing.T) {
	each(t, func(t *testing.T, conn *db.DB) {
		ctx := conn.Context(t.Context())
		count, err := db.Table("dbtest_users").Count(db.Writer(ctx))
		if err != nil || count == 0 {
			t.Fatalf("db.Writer(ctx) Count = (%d, %v), want non-zero and nil error", count, err)
		}
	})
}
