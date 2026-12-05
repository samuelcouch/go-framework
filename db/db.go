// Package db runs database queries on PostgreSQL, MySQL, MariaDB, and SQLite
// on top of [database/sql].
//
// Top-level functions such as [Table], [Select], [SelectOne], [Exec], and
// [Transaction] run against the connection carried by their context, whether
// that is the application's default database, a named connection from
// [Connection], or an open transaction. Any helper that accepts ctx joins its
// caller's transaction automatically:
//
//	err := db.Transaction(r, func(ctx context.Context) error {
//		return orders.Place(ctx, cart)
//	})
//
// You can build queries with [Table] or write SQL directly with ? placeholders
// on every dialect:
//
//	var users []User
//	err := db.Table("users").Where("votes", ">", 100).OrderBy("name").Get(ctx, &users)
//
//	err = db.Select(ctx, &users, "select * from users where active = ?", true)
//
// A ? inside quotes is treated as literal text, so 'why?' stays unchanged.
// Write ?? for a literal question mark outside quotes, such as PostgreSQL's
// jsonb ? operator.
//
// Times are written and read in UTC regardless of their Go location, and each
// connection configures its session time zone to UTC so database defaults like
// CURRENT_TIMESTAMP match the timestamps your application writes.
//
// Database drivers live in their own subpackages (db/postgres, db/mysql, and
// db/sqlite) so your binary only compiles the drivers you register.
package db

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.laravel.com/config"
	"go.laravel.com/crypt"
	"go.laravel.com/internal/querylog"
	"go.laravel.com/internal/telemetry"
)

// Dialect identifies the SQL dialect a database speaks. The query builder and
// schema builder use it to generate dialect-specific SQL.
type Dialect int

const (
	// Postgres is the PostgreSQL dialect.
	Postgres Dialect = iota + 1
	// MySQL is the MySQL dialect.
	MySQL
	// MariaDB is the MariaDB dialect.
	MariaDB
	// SQLite is the SQLite dialect.
	SQLite
)

// String returns the lowercase name of the dialect, such as "postgres" or
// "sqlite".
func (d Dialect) String() string {
	switch d {
	case Postgres:
		return "postgres"
	case MySQL:
		return "mysql"
	case MariaDB:
		return "mariadb"
	case SQLite:
		return "sqlite"
	}

	return fmt.Sprintf("Dialect(%d)", int(d))
}

// Driver opens connections to a database engine and classifies its errors. The
// framework provides postgres.Driver, mysql.Driver, and sqlite.Driver.
type Driver interface {
	// Schemes returns the URL schemes this driver handles, such as "postgres".
	Schemes() []string
	// Open configures and returns a connection pool for cfg.URL along with its
	// SQL dialect. Like [sql.Open], Open validates the configuration without
	// opening a network connection.
	Open(cfg Config) (*sql.DB, Dialect, error)
	// Failure classifies an error returned by the underlying database driver.
	Failure(err error) Failure
	// Code returns the database's code for an error returned by the
	// underlying database driver, such as PostgreSQL's SQLSTATE 23505 or
	// MySQL's error number 1062, or "" when the error has none. Spans
	// export it as error.type and db.response.status_code.
	Code(err error) string
}

// Failure classifies a database error so application code can react to common
// conditions such as duplicate keys or deadlocks using [FailureOf].
type Failure int

const (
	// OtherFailure represents any error that does not match a more specific
	// failure category.
	OtherFailure Failure = iota
	// UniqueViolation indicates that an insert or update violated a unique
	// index or primary key constraint.
	UniqueViolation
	// ForeignKeyViolation indicates that a row referenced a missing parent key
	// or a delete attempted to remove a row still referenced by another table.
	ForeignKeyViolation
	// Deadlock indicates that the database canceled a transaction to break a
	// deadlock or serialization conflict. Retrying the transaction may succeed.
	Deadlock
	// LockTimeout indicates that a statement timed out waiting for a lock, or
	// that SQLite reported the database as busy. Retrying may succeed.
	LockTimeout
	// MissingDatabase indicates that the configured database does not exist on
	// the server.
	MissingDatabase
	// ConnectionFailure indicates any other failure while opening a connection,
	// such as an unreachable server or rejected credentials.
	ConnectionFailure
	// InvalidValue indicates that a value cannot be converted to its column
	// type, such as "abc" for a PostgreSQL UUID column or an out-of-range
	// number.
	InvalidValue
	// CheckViolation indicates that a row violated a check constraint, such as
	// a negative price where [Blueprint.Check] requires price >= 0.
	CheckViolation
	// LostConnection indicates that a connection dropped while executing a
	// query, such as after a server restart or failover to a read-only replica.
	// Retrying on a fresh connection may succeed.
	LostConnection
)

// Config configures a database connection pool opened with [Open].
type Config struct {
	// URL is the database connection URL, such as postgres://user@host/app,
	// mysql://user:secret@host/app, mariadb://user@host/app, or
	// sqlite:storage/database.sqlite. The URL scheme selects the driver.
	URL string
	// BasePath is the directory used to resolve relative SQLite paths. When
	// empty, relative paths resolve against the current working directory.
	BasePath string
	// MaxConnections limits how many connections the pool can open at once.
	// Zero defaults to 10.
	MaxConnections int
	// IdleTimeout sets how long an unused connection stays open in the pool.
	// Zero defaults to five minutes.
	IdleTimeout time.Duration
	// MaxLifetime sets how long a connection can remain open before the pool
	// replaces it, which helps rebalance connections across replicas after a
	// failover. Zero keeps connections open indefinitely while in use.
	MaxLifetime time.Duration
	// TimePrecision sets the timestamp precision for the connection as a power
	// of ten from [time.Microsecond] to [time.Second]. Bound timestamps are
	// truncated to this precision instead of rounded by the database, and the
	// schema builder creates time columns with matching fractional digits. Zero
	// defaults to [time.Microsecond].
	TimePrecision time.Duration
	// Name identifies this connection in [ExecutedQuery], such as "default" for
	// the application's primary database or "reporting" for a named connection.
	Name string
	// Logger logs executed queries at debug level with their SQL, duration, and
	// dialect, omitting bound parameter values. When nil, query logging is off.
	Logger *slog.Logger
	// Listener receives an [ExecutedQuery] after every query that completes
	// without error. When nil, no listener runs.
	Listener Listener
	// WriteURL is the writer's connection string, such as
	// postgres://app@primary/app. When set, writes and transactions run on
	// WriteURL instead of URL, and URL remains the base that host-only
	// ReadHosts entries take their credentials, database, and options from.
	// Its scheme must be one of the driver's that URL selects. When empty,
	// URL is the writer.
	WriteURL string
	// ReadHosts lists read replicas. Select queries outside a transaction run
	// on a randomly chosen replica, while writes and transactions use the
	// writer. An entry is either a full URL, such as
	// "postgres://reader@replica-1/app", which the replica uses as written,
	// or a host, such as "replica-1:5432", which replaces URL's host and keeps
	// its credentials, database, and options. When empty, every query runs on
	// the writer.
	ReadHosts []string
	// Sticky controls where subsequent reads in the same request or command
	// go after a write. The zero value, [config.StickyAfterWrites], sends them
	// to the writer so callers read their own writes while replicas catch up.
	// [config.NeverSticky] keeps them on the replicas.
	Sticky config.Sticky
	// StatementSavepoints wraps each statement inside a PostgreSQL transaction
	// with a savepoint so a failed statement leaves the transaction usable,
	// matching MySQL and SQLite at the cost of an extra round trip per
	// statement. Statements in a savepoint of the transaction, such as a
	// nested [Transaction], aren't wrapped: a failed one aborts the
	// savepoint, which then fails to release and rolls back.
	StatementSavepoints bool
	// Init lists SQL statements run on every new connection opened by the pool
	// (including read replicas), such as "set search_path to app, public" or
	// SQLite PRAGMAs. If any statement fails, opening the connection fails.
	Init []string
}

// WrapConnector wraps connector so every new connection opened by the pool
// executes [Config.Init] statements in order. Drivers call WrapConnector before
// passing connector to [sql.OpenDB]. When Init is empty, WrapConnector returns
// connector unchanged.
func (cfg Config) WrapConnector(connector driver.Connector) driver.Connector {
	if len(cfg.Init) == 0 {
		return connector
	}

	return initConnector{Connector: connector, init: slices.Clone(cfg.Init)}
}

type initConnector struct {
	driver.Connector
	init []string
}

func (c initConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	execer, ok := conn.(driver.ExecerContext)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("db: driver connection does not support ExecContext for Init statements")
	}
	for _, stmt := range c.init {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := execer.ExecContext(ctx, stmt, nil); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("db: connection init %q: %w", stmt, err)
		}
	}

	return conn, nil
}

// Apply configures pool limits on pool from cfg. Drivers call Apply inside
// [Driver.Open].
func (cfg Config) Apply(pool *sql.DB) {
	connections := cmp.Or(cfg.MaxConnections, 10)
	pool.SetMaxOpenConns(connections)
	pool.SetMaxIdleConns(connections)
	pool.SetConnMaxIdleTime(cmp.Or(cfg.IdleTimeout, 5*time.Minute))
	pool.SetConnMaxLifetime(cfg.MaxLifetime)
}

// fractionalDigits returns how many fractional digits of seconds a time
// precision keeps.
func fractionalDigits(precision time.Duration) (int, error) {
	precision = cmp.Or(precision, time.Microsecond)
	for digits, unit := 0, time.Second; unit >= time.Microsecond; digits, unit = digits+1, unit/10 {
		if precision == unit {
			return digits, nil
		}
	}

	return 0, fmt.Errorf("db: the time precision %v isn't a power of ten from 1µs to 1s, such as time.Millisecond", precision)
}

// DB runs queries against a connection pool, or against a transaction when
// created by [Transaction] or [DB.Begin]. DB is safe for concurrent use. Inside
// a transaction, queries serialize on the transaction's single connection, as
// described on [Concurrent].
type DB struct {
	*database
	// tx is the transaction or savepoint that d runs on, or nil for the
	// pool.
	tx *transaction
}

// A database is what a pool shares with every transaction on it.
type database struct {
	pool *sql.DB
	// apart is the writer's pool for [DB.Apart].
	apart *sql.DB
	// readers are the read replicas' pools, or none.
	readers  []*sql.DB
	sticky   bool
	dialect  Dialect
	driver   Driver
	logger   *slog.Logger
	listener Listener
	name     string
	// url is the writer's URL, and basePath resolves its relative SQLite
	// path, for the command-line clients that dump and load a schema.
	url, basePath string
	init          []string
	// precision is how finely the connection keeps times, and digits is
	// how many fractional digits of seconds that is.
	precision           time.Duration
	digits              int
	statementSavepoints bool
	encrypter           *crypt.Encrypter
	// preparing is the pool that PrepareContext prepares statements on
	// outside a transaction, whose connections are a [preparer].
	preparing *sql.DB
	morphs    []any
	// err is the error that every query fails with, for a database that
	// [Unavailable] returns.
	err error
}

// with returns a copy of d, on the same transaction, with the database
// settings that set changes.
func (d *DB) with(set func(c *database)) *DB {
	c := *d.database
	set(&c)

	return &DB{database: &c, tx: d.tx}
}

// Open configures a [DB] for cfg.URL using the matching driver from drivers.
// Like [sql.Open], Open does not establish a network connection until the first
// query runs. It returns an error if the URL is invalid, cfg.TimePrecision is
// unsupported, or no registered driver handles the URL scheme.
func Open(cfg Config, drivers ...Driver) (*DB, error) {
	scheme, _, ok := strings.Cut(cfg.URL, ":")
	if !ok || scheme == "" {
		return nil, fmt.Errorf("db: %q isn't a database URL, such as postgres://user@127.0.0.1/app", redact(cfg.URL))
	}
	scheme = strings.ToLower(scheme)

	digits, err := fractionalDigits(cfg.TimePrecision)
	if err != nil {
		return nil, err
	}

	var schemes []string
	for _, driver := range drivers {
		if slices.Contains(driver.Schemes(), scheme) {
			pool, dialect, err := openWriter(cfg, driver)
			if err != nil {
				return nil, err
			}
			apart, err := openApart(cfg, driver, pool)
			if err != nil {
				_ = pool.Close()
				return nil, err
			}
			readers, err := openReaders(cfg, driver)
			if err != nil {
				closeAll([]*sql.DB{pool, apart})
				return nil, err
			}

			d := &DB{database: &database{
				pool:                pool,
				apart:               apart,
				readers:             readers,
				sticky:              len(readers) > 0 && cfg.Sticky == config.StickyAfterWrites,
				dialect:             dialect,
				driver:              driver,
				logger:              cfg.Logger,
				listener:            cfg.Listener,
				name:                cfg.Name,
				url:                 cmp.Or(cfg.WriteURL, cfg.URL),
				basePath:            cfg.BasePath,
				init:                slices.Clone(cfg.Init),
				precision:           cmp.Or(cfg.TimePrecision, time.Microsecond),
				digits:              digits,
				statementSavepoints: cfg.StatementSavepoints && dialect == Postgres,
			}}
			d.preparing = sql.OpenDB(preparer{d})

			return d, nil
		}
		schemes = append(schemes, driver.Schemes()...)
	}

	if len(drivers) == 0 {
		return nil, fmt.Errorf("db: the database URL's scheme is %s, but the application has no database drivers: add one, such as postgres.Driver, to Options.Drivers", scheme)
	}

	return nil, fmt.Errorf("db: the database URL's scheme is %s, but the application's drivers open %s: add the driver for %s to Options.Drivers", scheme, strings.Join(schemes, ", "), scheme)
}

// redact hides a URL's password.
func redact(rawURL string) string {
	at := strings.LastIndex(rawURL, "@")
	scheme := strings.Index(rawURL, "://")
	if at < 0 || scheme < 0 || at < scheme {
		return rawURL
	}
	credentials := rawURL[scheme+3 : at]
	if user, _, ok := strings.Cut(credentials, ":"); ok {
		return rawURL[:scheme+3] + user + ":xxxxx" + rawURL[at:]
	}

	return rawURL
}

// Unavailable returns a [DB] whose every query fails with err. Applications
// without a configured database URL use Unavailable so any query reports why
// the database is missing.
func Unavailable(err error) *DB {
	return &DB{database: &database{err: err}}
}

// Close closes the primary connection pool and all read replica pools. Calling
// Close on a transaction does nothing; use [DB.Commit] or [DB.Rollback]
// instead.
func (d *DB) Close() error {
	if d.pool == nil || d.tx != nil {
		return nil
	}
	errs := []error{d.preparing.Close(), d.pool.Close(), d.apart.Close()}
	for _, reader := range d.readers {
		errs = append(errs, reader.Close())
	}

	return errors.Join(errs...)
}

// WithEncrypter returns a shallow copy of d that encrypts and decrypts
// [crypt.Encrypted] values using encrypter. Bound encrypted values serialize as
// ciphertext, and scanned columns decrypt into the target field.
func (d *DB) WithEncrypter(encrypter *crypt.Encrypter) *DB {
	return d.with(func(c *database) { c.encrypter = encrypter })
}

// Morphs returns the model types registered with [DB.WithMorphs] for resolving
// polymorphic relationship type columns.
func (d *DB) Morphs() []any {
	return d.morphs
}

// WithMorphs returns a shallow copy of d that registers models, such as
// models.Post{}, for resolving polymorphic relationship type columns.
func (d *DB) WithMorphs(models ...any) *DB {
	return d.with(func(c *database) { c.morphs = models })
}

// Dialect returns the SQL [Dialect] this connection speaks.
func (d *DB) Dialect() Dialect {
	return d.dialect
}

// TimePrecision returns the configured [Config.TimePrecision] for this
// connection. Queries truncate bound timestamps to this precision.
func (d *DB) TimePrecision() time.Duration {
	return d.precision
}

// Pool returns the underlying writer [*sql.DB] for libraries that require one,
// or nil when the database was created with [Unavailable]. Queries run directly
// on the returned pool do not join any transaction active on d.
func (d *DB) Pool() *sql.DB {
	return d.pool
}

// InTransaction reports whether d represents an active transaction or
// savepoint.
func (d *DB) InTransaction() bool {
	return d.tx != nil
}

// Exec runs a SQL statement with ? placeholders, expanding any [Expr] arguments
// such as [In] or [Rows], and returns its [sql.Result].
func (d *DB) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	query, args, err := expand(query, args)
	if err != nil {
		return nil, err
	}

	return d.ExecContext(ctx, d.rebind(query), args...)
}

// Unprepared runs one or more semicolon-separated SQL statements directly
// without preparing them or binding parameters, such as a multi-statement DDL
// script:
//
//	_, err := conn.Unprepared(ctx, `
//		create table audit_logs (id integer primary key, message text);
//		create index audit_logs_message_index on audit_logs (message);
//	`)
//
// Never interpolate untrusted input into query.
func (d *DB) Unprepared(ctx context.Context, query string) (sql.Result, error) {
	if err := d.usable(); err != nil {
		return nil, err
	}
	if d.tx == nil && (d.dialect == MySQL || d.dialect == MariaDB) && d.driver != nil && d.url != "" {
		multiURL, err := withMultiStatements(d.url)
		if err != nil {
			return nil, err
		}
		pool, _, err := d.driver.Open(Config{
			URL:            multiURL,
			MaxConnections: 1,
			Init:           d.init,
		})
		if err != nil {
			return nil, err
		}
		defer func() { _ = pool.Close() }()

		start := time.Now()
		d.wrote(ctx)
		result, err := pool.ExecContext(ctx, query)
		d.recordWrite(ctx, query, err)

		return result, d.finish(ctx, query, start, err)
	}

	return d.ExecContext(ctx, query)
}

func withMultiStatements(rawURL string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("db: the database URL isn't valid: %w", errors.Unwrap(err))
	}
	q := u.Query()
	q.Set("multiStatements", "true")
	u.RawQuery = q.Encode()

	return u.String(), nil
}

// Select runs a query with ? placeholders and returns every row scanned as T:
//
//	titles, err := conn.Select[string](ctx, "select title from posts where user_id = ?", id)
func (d *DB) Select[T any](ctx context.Context, query string, args ...any) ([]T, error) {
	rows := []T{}
	err := d.SelectInto(ctx, &rows, query, args...)

	return rows, err
}

// SelectInto runs a query with ? placeholders and scans every row into dst,
// which must be a pointer to a slice of structs or scalar values. SelectInto
// panics if dst is not a pointer to a slice.
func (d *DB) SelectInto(ctx context.Context, dst any, query string, args ...any) error {
	query, args, err := expand(query, args)
	if err != nil {
		return err
	}
	rows, err := d.rows(ctx, statementHold, d.rebind(query), args...)
	if err != nil {
		return err
	}

	return scanAll(rows, dst, source{})
}

// SelectOne runs a query with ? placeholders and returns the first row scanned
// as T. If no row matches, SelectOne returns a [*NotFoundError], which maps to
// HTTP 404:
//
//	count, err := conn.SelectOne[int](ctx, "select count(*) from posts where active = ?", true)
func (d *DB) SelectOne[T any](ctx context.Context, query string, args ...any) (T, error) {
	var value T
	err := d.SelectOneInto(ctx, &value, query, args...)

	return value, err
}

// SelectOneInto runs a query with ? placeholders and scans the first row into
// dst, which must be a pointer to a struct or scalar value. If no row matches,
// SelectOneInto returns a [*NotFoundError], which maps to HTTP 404.
func (d *DB) SelectOneInto(ctx context.Context, dst any, query string, args ...any) error {
	query, args, err := expand(query, args)
	if err != nil {
		return err
	}
	rows, err := d.rows(ctx, statementHold, d.rebind(query), args...)
	if err != nil {
		return err
	}

	return scanOne(rows, dst, source{})
}

// SelectSets runs a query that returns multiple result sets, such as a MySQL or
// MariaDB stored procedure call, and scans each result set into the
// corresponding slice pointer in dsts:
//
//	var users []User
//	var orders []Order
//	err := conn.SelectSets(ctx, []any{&users, &orders}, "call customer_summary(?)", id)
//
// SelectSets returns an error if the query produces fewer result sets than
// len(dsts), and ignores any extra result sets beyond len(dsts).
func (d *DB) SelectSets(ctx context.Context, dsts []any, query string, args ...any) error {
	query, args, err := expand(query, args)
	if err != nil {
		return err
	}
	rows, err := d.rows(ctx, statementHold, d.rebind(query), args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	for i, dst := range dsts {
		if i > 0 && !rows.NextResultSet() {
			if err := rows.Err(); err != nil {
				return err
			}
			return fmt.Errorf("db: the query returned %d result sets, but SelectSets was given %d slices to scan them into", i, len(dsts))
		}
		if err := scanSet(rows, dst, source{}); err != nil {
			return err
		}
	}

	return nil
}

// The four methods below are database/sql's own. They pass the query to the
// driver as written, without rewriting ? placeholders, so a *DB serves
// libraries that take these methods, such as code that sqlc generates.

// ExecContext runs query as written without rewriting ? placeholders, matching
// the [database/sql] interface for libraries such as sqlc.
func (d *DB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if err := d.usable(); err != nil {
		return nil, err
	}
	args, err := d.bound(ctx, args)
	if err != nil {
		return nil, err
	}
	if d.tx == nil {
		start := time.Now()
		d.wrote(ctx)
		result, err := d.pool.ExecContext(ctx, query, args...)
		d.recordWrite(ctx, query, err)
		return result, d.finish(ctx, query, start, err)
	}

	release, err := d.hold(ctx, statementHold)
	if err != nil {
		return nil, err
	}

	return d.execHeld(ctx, release, query, args...)
}

// execHeld runs a statement on the transaction, whose level the caller
// holds, lets go of the level, and then finishes the statement.
func (d *DB) execHeld(ctx context.Context, release func(), query string, args ...any) (sql.Result, error) {
	start := time.Now()
	d.guard(ctx)
	result, err := d.tx.ExecContext(ctx, query, args...)
	d.recordWrite(ctx, query, err)
	release()

	return result, d.finish(ctx, query, start, err)
}

// hold takes the transaction's level as kind, and fails as a query does when
// the transaction has ended while it waited.
func (d *DB) hold(ctx context.Context, kind holdKind) (func(), error) {
	release, err := d.tx.level.take(ctx, kind)
	if err != nil {
		return nil, err
	}
	if err := d.usable(); err != nil {
		release()
		return nil, err
	}

	return release, nil
}

// QueryContext runs query as written without rewriting ? placeholders, matching
// the [database/sql] interface. Inside a transaction, QueryContext reads all
// rows into memory before returning so the transaction connection stays free
// for subsequent queries. Use [Cursor] to stream large result sets.
func (d *DB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	rows, err := d.rows(ctx, statementHold, query, args...)
	if err != nil {
		return nil, err
	}
	if d.tx == nil {
		return stream{rows}.rows()
	}
	replayed, err := read(rows, false)
	if err != nil {
		return nil, err
	}

	return replayed.rows(ctx)
}

// rows runs a query as written, as QueryContext does, holding a
// transaction's level as kind until the rows close. Its span lasts until the
// rows close, too. An error that the database reports while the rows are
// read, such as MySQL's for a row that NoWait found locked, is a
// [*QueryError] too, so FailureOf classifies it.
func (d *DB) rows(ctx context.Context, kind holdKind, query string, args ...any) (*rows, error) {
	if err := d.usable(); err != nil {
		return nil, err
	}
	args, err := d.bound(ctx, args)
	if err != nil {
		return nil, err
	}
	if d.tx == nil {
		start := time.Now()
		sqlRows, err := d.reader(ctx, query).QueryContext(ctx, query, args...)
		d.recordWrite(ctx, query, err)
		if err != nil {
			return nil, d.finish(ctx, query, start, err)
		}
		return &rows{Rows: sqlRows, ctx: ctx, db: d, sql: query, start: start}, nil
	}

	release, err := d.hold(ctx, kind)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	d.guard(ctx)
	sqlRows, err := d.tx.QueryContext(ctx, query, args...)
	if err != nil {
		release()
		return nil, d.finish(ctx, query, start, err)
	}
	d.recordWrite(ctx, query, nil)

	return &rows{Rows: sqlRows, ctx: ctx, db: d, sql: query, start: start, release: release}, nil
}

type rows struct {
	*sql.Rows
	ctx      context.Context
	db       *DB
	sql      string
	start    time.Time
	release  func()
	finished bool
}

func (r *rows) Err() error {
	return r.db.wrap(r.sql, r.Rows.Err())
}

func (r *rows) Close() error { return r.closeWith(nil) }

// closeWith closes the rows, and finishes the query with failed when the
// rows themselves report no error.
func (r *rows) closeWith(failed error) error {
	rowErr := cmp.Or(r.Rows.Err(), failed)
	err := r.Rows.Close()
	if r.release != nil {
		r.release()
		r.release = nil
	}
	if !r.finished {
		r.finished = true
		_ = r.db.finish(r.ctx, r.sql, r.start, cmp.Or(rowErr, err))
	}

	return err
}

// QueryRowContext runs a query expected to return at most one row without
// rewriting ? placeholders, matching the [database/sql] interface. Any error is
// deferred until the caller calls Scan on the returned [*sql.Row].
func (d *DB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	rows, err := d.rows(ctx, statementHold, query, args...)
	if err != nil {
		return replay{err: err}.row(ctx)
	}
	replayed, err := read(rows, true)
	if err != nil {
		return replay{err: err}.row(ctx)
	}

	return replayed.row(ctx)
}

// PrepareContext prepares query as written without rewriting ? placeholders,
// matching the [database/sql] interface. Inside a transaction, the prepared
// statement serializes with other transaction work (see [Concurrent]), buffers
// query rows like [DB.QueryContext], and closes when the transaction ends.
func (d *DB) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	if err := d.usable(); err != nil {
		return nil, err
	}
	if d.tx != nil {
		pool, err := d.tx.statements.open(d)
		if err != nil {
			return nil, err
		}
		return pool.PrepareContext(ctx, query)
	}

	return d.preparing.PrepareContext(ctx, query)
}

// finish logs, traces, and listens to a query, and wraps its error.
func (d *DB) finish(ctx context.Context, query string, start time.Time, err error) error {
	wrapped := d.wrap(query, err)
	spanCtx, span := d.startSpan(ctx, query, start)
	if err == nil {
		d.listen(ctx, query, start)
	}
	if d.logger != nil && !querylog.IsQuiet(ctx) && d.logger.Enabled(spanCtx, slog.LevelDebug) {
		elapsed := float64(time.Since(start).Microseconds()) / 1000
		d.logger.DebugContext(spanCtx, "query", "sql", telemetry.SQL{Text: query, DoubleQuotedStrings: d.dialect.doubleQuotedStrings()}, "duration_ms", elapsed, "dialect", d.dialect.String())
	}
	if span != nil {
		if queryErr, ok := wrapped.(*QueryError); ok && queryErr.Code != "" {
			span.SetAttributes(attribute.String("db.response.status_code", queryErr.Code))
		}
		telemetry.End(span, wrapped)
	}

	return wrapped
}

// wrap returns err as a [*QueryError] with its failure classified.
func (d *DB) wrap(query string, err error) error {
	if err == nil {
		return nil
	}

	return &QueryError{SQL: query, Err: err, Failure: d.driver.Failure(err), Code: d.driver.Code(err)}
}

// QueryError wraps an error returned by the database driver along with the SQL
// statement and its classified [Failure]. The message holds the SQL with its
// placeholders, not the bound values, though the database's own message may
// repeat one, as PostgreSQL's does for a value it can't cast. A span exports
// only the error's code, as "database error 22P02".
type QueryError struct {
	// SQL is the statement sent to the database with dialect placeholders.
	SQL string
	// Err is the underlying driver error.
	Err error
	// Failure classifies Err for callers checking [FailureOf].
	Failure Failure
	// Code is the database's code for Err, such as PostgreSQL's SQLSTATE
	// 22P02 or MySQL's error number 1366, or "" when it has none.
	Code string
}

// TraceSummary returns the error.type and status description that a span
// exports for the error: its code, never the database's message.
func (e *QueryError) TraceSummary() (string, string) {
	if e.Code == "" {
		return "_OTHER", "database error"
	}

	return e.Code, "database error " + e.Code
}

// Error returns the underlying driver error along with the SQL statement,
// unless the query failed before reaching the database.
func (e *QueryError) Error() string {
	if e.Failure == ConnectionFailure || e.Failure == MissingDatabase {
		return e.Err.Error()
	}

	return fmt.Sprintf("%v (SQL: %s)", e.Err, e.SQL)
}

// Unwrap returns the underlying driver error.
func (e *QueryError) Unwrap() error {
	return e.Err
}

// FailureOf returns the classified [Failure] for err, or [OtherFailure] if err
// does not wrap a [*QueryError].
func FailureOf(err error) Failure {
	if queryErr, ok := errors.AsType[*QueryError](err); ok {
		return queryErr.Failure
	}

	return OtherFailure
}

// IsUniqueViolation reports whether err is a [UniqueViolation], such as a
// duplicate email address rejected by a unique index.
func IsUniqueViolation(err error) bool {
	return FailureOf(err) == UniqueViolation
}

// NotFoundError is returned when a query expecting a row finds none. It maps to
// an HTTP 404 response and matches [sql.ErrNoRows] with [errors.Is].
type NotFoundError struct {
	// Table is the queried table name, or empty for raw queries.
	Table string
}

// Error returns a message describing the missing row.
func (e *NotFoundError) Error() string {
	if e.Table == "" {
		return "db: no row matched the query"
	}

	return "db: no row in " + e.Table + " matched the query"
}

// StatusCode returns 404.
func (e *NotFoundError) StatusCode() int { return 404 }

// Is reports whether target is [sql.ErrNoRows].
func (e *NotFoundError) Is(target error) bool { return target == sql.ErrNoRows }

// IsNotFound reports whether err represents a missing row from a query,
// matching both [*NotFoundError] and [sql.ErrNoRows] anywhere in err's chain.
func IsNotFound(err error) bool {
	return errors.Is(err, sql.ErrNoRows)
}

// MultipleRowsError is returned by [Query.Sole] when a query expecting a single
// row matches more than one.
type MultipleRowsError struct {
	// Table is the queried table name.
	Table string
}

// Error returns a message naming the table that returned multiple rows.
func (e *MultipleRowsError) Error() string {
	return "db: more than one row in " + e.Table + " matched a query that expected one"
}
