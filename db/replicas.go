package db

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"

	"go.laravel.com/internal/scope"
)

// openWriter opens the pool that runs writes and transactions: cfg.WriteURL
// when it's set, and cfg.URL otherwise.
func openWriter(cfg Config, driver Driver) (*sql.DB, Dialect, error) {
	if cfg.WriteURL == "" {
		return driver.Open(cfg)
	}
	writer := cfg
	writer.URL = cfg.WriteURL
	pool, dialect, err := openEndpoint(writer, driver)
	if err != nil {
		return nil, 0, fmt.Errorf("db: the write URL %s: %w", redact(cfg.WriteURL), err)
	}

	return pool, dialect, nil
}

// openApart opens the writer's pool for [DB.Apart], of two connections. A
// writer of one connection, such as SQLite's :memory:, whose connections are
// each a database of their own, is its own.
func openApart(cfg Config, driver Driver, writer *sql.DB) (*sql.DB, error) {
	if writer.Stats().MaxOpenConnections == 1 {
		return writer, nil
	}
	cfg.MaxConnections = 2
	pool, _, err := openWriter(cfg, driver)

	return pool, err
}

// openReaders opens a pool for each of cfg.ReadHosts. An entry with a
// scheme, such as postgres://reader@replica-1/app, is the replica's URL. Any
// other entry is a host: cfg.URL with its host replaced, so the replica keeps
// that URL's credentials, database, and options, and its port unless the
// entry names one.
func openReaders(cfg Config, driver Driver) ([]*sql.DB, error) {
	var base *url.URL
	var readers []*sql.DB
	for _, entry := range cfg.ReadHosts {
		replica := cfg
		replica.URL = entry
		if !strings.Contains(entry, "://") {
			if base == nil {
				u, err := url.Parse(cfg.URL)
				if err != nil || u.Host == "" {
					closeAll(readers)
					return nil, fmt.Errorf("db: the read host %s needs a database server's URL to take the rest of its URL from, such as postgres://user@primary/app, but the URL is %s", entry, redact(cfg.URL))
				}
				base = u
			}
			base.Host = withPort(entry, cfg.URL)
			replica.URL = base.String()
		}
		pool, _, err := openEndpoint(replica, driver)
		if err != nil {
			closeAll(readers)
			return nil, fmt.Errorf("db: the read host %s: %w", redact(entry), err)
		}
		readers = append(readers, pool)
	}

	return readers, nil
}

// withPort returns host with rawURL's port when host names none, so a replica
// listed as replica-1 shares the primary's port.
func withPort(host, rawURL string) string {
	u, _ := url.Parse(rawURL)
	if (&url.URL{Host: host}).Port() != "" || u.Port() == "" {
		return host
	}

	return net.JoinHostPort(strings.Trim(host, "[]"), u.Port())
}

// openEndpoint opens cfg.URL with driver, which must handle its scheme, since
// one connection's writer and replicas share a dialect.
func openEndpoint(cfg Config, driver Driver) (*sql.DB, Dialect, error) {
	scheme, _, _ := strings.Cut(cfg.URL, ":")
	if !slices.Contains(driver.Schemes(), strings.ToLower(scheme)) {
		return nil, 0, fmt.Errorf("its scheme is %s, but the connection's driver opens %s", scheme, strings.Join(driver.Schemes(), ", "))
	}

	return driver.Open(cfg)
}

func closeAll(pools []*sql.DB) {
	for _, pool := range pools {
		_ = pool.Close()
	}
}

// Writer returns a shallow copy of d that routes all reads to the primary
// writer instead of read replicas, which is useful when reading a row that
// another request just wrote. The writer is [Config.WriteURL] when it's set,
// and [Config.URL] otherwise. When d has no configured [Config.ReadHosts],
// Writer returns d unchanged.
func (d *DB) Writer() *DB {
	if len(d.readers) == 0 {
		return d
	}
	return d.with(func(c *database) { c.readers = nil })
}

// Apart returns a shallow copy of d that runs every query on the writer, on
// a pool of two connections of its own, so its queries never wait for the
// connections that d's other queries hold, such as a queued job's long
// transaction. The database queue and workflow store renew their leases on
// it, so a worker keeps them while its jobs hold every connection of d. A
// writer of one connection, such as SQLite's :memory:, has no other pool.
// Closing d closes Apart's pool.
func (d *DB) Apart() *DB {
	return d.with(func(c *database) { c.pool, c.readers = c.apart, nil })
}

// Writer returns a copy of ctx bound to its database connection's primary
// writer instead of read replicas, so a single query, model lookup, or raw SQL
// statement reads from the primary without sticking the rest of the request to
// the writer:
//
//	order, err := db.Table("orders").Find[Order](db.Writer(r), id)
//	post, err := model.Find[models.Post](db.Writer(r), id)
//
// Writer panics if ctx carries neither an application nor a database
// connection.
func Writer(ctx context.Context) context.Context {
	return connection(ctx, "db.Writer").Writer().Context(ctx)
}

// TrackWrites returns a copy of ctx that records which sticky connections have
// written during the current unit of work so subsequent reads on those
// connections route to the writer. Prior writes are not carried over.
//
// HTTP requests, console commands, and queued jobs already run with write
// tracking enabled, so call TrackWrites only for custom long-lived loops such
// as a message consumer.
func TrackWrites(ctx context.Context) context.Context {
	return context.WithValue(ctx, writesKey{}, &writes{})
}

// ReadFromWriter forces all subsequent reads on every connection in ctx's
// request, command, or job to use the writer instead of read replicas:
//
//	db.ReadFromWriter(r)
//
// Outside a request, command, or job that already tracks writes, pass the
// returned context to subsequent queries.
func ReadFromWriter(ctx context.Context) context.Context {
	w := writesIn(ctx)
	if w == nil {
		ctx = TrackWrites(ctx)
		w = writesIn(ctx)
	}
	w.mu.Lock()
	w.all = true
	w.mu.Unlock()

	return ctx
}

type writesKey struct{}

// writes records the connections that a request or command wrote to, by
// their writer's pool.
type writes struct {
	mu    sync.Mutex
	pools map[*sql.DB]bool
	all   bool
}

func writesIn(ctx context.Context) *writes {
	w, _ := ctx.Value(writesKey{}).(*writes)

	return w
}

// reader returns the pool that runs query: a read replica for a select
// outside a transaction, unless the context reads from the writer, and the
// writer otherwise. A statement that the writer runs counts as a write for
// a sticky connection, even on a [DB.Writer] handle without replicas, so
// later reads through the connection's replicas see it.
func (d *DB) reader(ctx context.Context, query string) *sql.DB {
	if len(d.readers) == 0 && !d.sticky {
		return d.pool
	}
	if !isSelect(query) {
		d.wrote(ctx)
		return d.pool
	}
	if len(d.readers) == 0 {
		return d.pool
	}
	if writes := scope.DatabaseWritesFor(ctx, d.pool); writes != nil && writes.ReadFromWriter {
		return d.pool
	}
	if w := writesIn(ctx); w != nil {
		w.mu.Lock()
		writer := w.all || d.sticky && w.pools[d.pool]
		w.mu.Unlock()
		if writer {
			return d.pool
		}
	}

	return d.readers[rand.IntN(len(d.readers))]
}

// wrote records a write to a sticky connection in the context.
func (d *DB) wrote(ctx context.Context) {
	if !d.sticky {
		return
	}
	if w := writesIn(ctx); w != nil {
		w.mu.Lock()
		if w.pools == nil {
			w.pools = map[*sql.DB]bool{}
		}
		w.pools[d.pool] = true
		w.mu.Unlock()
	}
}

// recordWrite tracks successful data changes for later requests in the same
// session, independently of the current request's sticky routing.
func (d *DB) recordWrite(ctx context.Context, query string, err error) {
	if err != nil {
		return
	}
	writes := scope.DatabaseWritesFor(ctx, d.pool)
	if writes == nil || writes.Written.Load() {
		return
	}
	op, _ := statementTarget(query)
	switch op {
	case "INSERT", "UPDATE", "DELETE", "REPLACE", "MERGE", "TRUNCATE":
		if d.tx != nil && d.tx.frame != nil {
			d.tx.frame.writes.Store(writes)
		} else {
			writes.Written.Store(true)
		}
	}
}

// isSelect reports whether a statement only reads, so a replica may run
// it. A statement that may write, such as insert ... returning, or a with
// clause, which may hold one on PostgreSQL, runs on the writer. So does a
// locking read, since a replica can't lock the writer's rows.
func isSelect(query string) bool {
	query = strings.TrimLeft(query, " \t\r\n(")
	if len(query) < 6 || !strings.EqualFold(query[:6], "select") {
		return false
	}
	if !containsFoldASCII(query[6:], "for") && !containsFoldASCII(query[6:], "lock") {
		return true
	}

	return !locking.MatchString(query)
}

// containsFoldASCII reports whether s contains the lowercase ASCII needle
// case-insensitively, without allocating.
func containsFoldASCII(s, needle string) bool {
	n := len(needle)
	if n == 0 || len(s) < n {
		return false
	}
	firstLo := needle[0]
	firstHi := firstLo - ('a' - 'A')
	for i := 0; i <= len(s)-n; i++ {
		c := s[i]
		if c != firstLo && c != firstHi {
			continue
		}
		match := true
		for j := 1; j < n; j++ {
			b := s[i+j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if b != needle[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}

	return false
}

// locking matches the lock clauses of PostgreSQL, MySQL, and MariaDB. A
// match inside a string literal sends a read to the writer, which is safe.
var locking = regexp.MustCompile(`(?i)\bfor\s+(update|share|no\s+key\s+update|key\s+share)\b|\block\s+in\s+share\s+mode\b`)
