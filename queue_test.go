package laravel_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
	"go.laravel.com/queuetest"
	"go.laravel.com/rate"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

// notes records what jobs and callbacks did, by test key, since a job is
// rebuilt from its JSON and can't hold the test's own values.
var notes struct {
	sync.Mutex
	m map[string][]string
}

func note(key, what string) int {
	notes.Lock()
	defer notes.Unlock()
	if notes.m == nil {
		notes.m = map[string][]string{}
	}
	notes.m[key] = append(notes.m[key], what)

	n := 0
	for _, w := range notes.m[key] {
		if w == what {
			n++
		}
	}

	return n
}

func noted(key string) []string {
	notes.Lock()
	defer notes.Unlock()

	return slices.Clone(notes.m[key])
}

// noteJob notes Note, and fails its first Fail runs.
type noteJob struct {
	Key  string
	Note string
	Fail int
}

func (j noteJob) Handle(ctx context.Context) error {
	if note(j.Key, j.Note) <= j.Fail {
		return fmt.Errorf("%s failed", j.Note)
	}

	return nil
}

func (j noteJob) Failed(ctx context.Context, err error) error {
	note(j.Key, "failed: "+err.Error())
	return nil
}

// retriedJob fails its first Fail runs, with three tries and no wait.
type retriedJob struct {
	Key  string
	Fail int
}

func (retriedJob) JobOptions() queue.Options { return queue.Options{Tries: 3} }

func (j retriedJob) Handle(ctx context.Context) error {
	if note(j.Key, "ran") <= j.Fail {
		return errors.New("the service timed out")
	}

	return nil
}

func (j retriedJob) Failed(ctx context.Context, err error) error {
	note(j.Key, "failed")
	return nil
}

// triedJob always fails, and may run Tries times.
type triedJob struct {
	Key   string
	Tries int
}

func (j triedJob) JobOptions() queue.Options { return queue.Options{Tries: j.Tries} }

func (j triedJob) Handle(ctx context.Context) error {
	note(j.Key, "ran")
	return errors.New("the service timed out")
}

// waitingJob fails, then waits an hour before its second try.
type waitingJob struct{ Key string }

func (waitingJob) JobOptions() queue.Options {
	return queue.Options{Tries: 2, Backoff: []time.Duration{time.Hour}}
}

func (j waitingJob) Handle(ctx context.Context) error {
	note(j.Key, "ran")
	return errors.New("not yet")
}

// optionsJob carries its options in a field, so they travel in its payload.
type optionsJob struct {
	Key     string
	Options queue.Options
}

func (j optionsJob) JobOptions() queue.Options { return j.Options }

func (j optionsJob) Handle(ctx context.Context) error {
	note(j.Key, "ran")
	return errors.New("not yet")
}

// uploadJob releases itself until Uploaded, and deletes itself when Gone.
type uploadJob struct {
	Uploaded, Gone bool
}

func (j uploadJob) Handle(ctx context.Context) error {
	switch {
	case j.Gone:
		return queue.Delete()
	case !j.Uploaded:
		return queue.Release(30 * time.Second)
	}

	return nil
}

// slowJob waits on its context longer than its timeout.
type slowJob struct{}

func (slowJob) JobOptions() queue.Options { return queue.Options{Timeout: 20 * time.Millisecond} }

func (slowJob) Handle(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return nil
	}
}

// numberJob notes its run's number and chains a job when Chain is set.
type numberJob struct {
	Key   string
	Chain bool
}

func (j numberJob) Handle(ctx context.Context) error {
	attempt := queue.AttemptOf(ctx)
	note(j.Key, fmt.Sprintf("run %d", attempt.Number()))
	if j.Chain {
		attempt.AppendToChain(noteJob{Key: j.Key, Note: "appended"})
		attempt.PrependToChain(noteJob{Key: j.Key, Note: "prepended"})
	}

	return nil
}

// debouncedJob runs once for the latest of quick dispatches with its Post.
type debouncedJob struct {
	Key  string
	Post int
	N    int
}

func (debouncedJob) JobOptions() queue.Options { return queue.Options{DebounceFor: time.Second} }

func (j debouncedJob) DebounceID() string { return fmt.Sprint(j.Post) }

func (j debouncedJob) Handle(ctx context.Context) error {
	note(j.Key, fmt.Sprintf("post %d dispatch %d", j.Post, j.N))
	return nil
}

// guardedJob runs behind middleware that notes around it and skips it
// when Skip is set.
type guardedJob struct {
	Key  string
	Skip bool
}

func (j guardedJob) Middleware() []queue.Middleware {
	around := func(name string) queue.Middleware {
		return func(ctx context.Context, next func(ctx context.Context) error) error {
			if name == "outer" {
				note(j.Key, "middleware for "+config.From(ctx).App.Name)
			}
			note(j.Key, "before "+name)
			err := next(ctx)
			note(j.Key, "after "+name)
			return err
		}
	}
	skip := func(ctx context.Context, next func(ctx context.Context) error) error {
		if j.Skip {
			return queue.Delete()
		}
		return next(ctx)
	}

	return []queue.Middleware{around("outer"), skip, around("inner")}
}

func (j guardedJob) Handle(ctx context.Context) error {
	note(j.Key, "handle")
	return nil
}

// batchNotes notes which of a batch's callbacks the worker called, with
// the batch's counts.
type batchNotes struct{ Key string }

func (c batchNotes) Then(ctx context.Context, batch *queue.Batch) error {
	note(c.Key, fmt.Sprintf("then %d/%d", batch.ProcessedJobs(), batch.TotalJobs))
	return nil
}

func (c batchNotes) Catch(ctx context.Context, batch *queue.Batch, err error) error {
	note(c.Key, fmt.Sprintf("catch %d failed: %v", batch.FailedJobs, err))
	return nil
}

func (c batchNotes) Finally(ctx context.Context, batch *queue.Batch) error {
	note(c.Key, fmt.Sprintf("finally cancelled=%t", batch.Cancelled()))
	return nil
}

// chainNotes notes a chain's failure, with a Catch that takes no batch.
type chainNotes struct{ Key string }

func (c chainNotes) Catch(ctx context.Context, err error) error {
	note(c.Key, "chain catch: "+err.Error())
	return nil
}

// pollJob checks for a result every minute, for at most an hour.
type pollJob struct{ Key string }

func (pollJob) JobOptions() queue.Options { return queue.Options{RetryFor: time.Hour} }

func (j pollJob) Handle(ctx context.Context) error {
	note(j.Key, "polled")
	return queue.Release(time.Minute)
}

// limitedJob runs once a minute per Key, behind a rate limit, for at most
// an hour.
type limitedJob struct{ Key string }

func (limitedJob) JobOptions() queue.Options { return queue.Options{RetryFor: time.Hour} }

func (j limitedJob) Middleware() []queue.Middleware {
	return []queue.Middleware{func(ctx context.Context, next func(ctx context.Context) error) error {
		if _, err := rate.Attempt(ctx, j.Key, rate.PerMinute(1)); err != nil {
			return err
		}
		return next(ctx)
	}}
}

func (j limitedJob) Handle(ctx context.Context) error {
	note(j.Key, "ran")
	return nil
}

// briefLimitedJob is a limitedJob that may only run for 30 seconds, less
// than its rate limit waits.
type briefLimitedJob struct{ limitedJob }

func (briefLimitedJob) JobOptions() queue.Options { return queue.Options{RetryFor: 30 * time.Second} }

// holdingJob holds one of the database's connections for two minutes, and
// may run twice.
type holdingJob struct{ Key string }

func (holdingJob) JobOptions() queue.Options {
	return queue.Options{Tries: 2, Timeout: 5 * time.Minute}
}

func (j holdingJob) Handle(ctx context.Context) error {
	note(j.Key, "ran")
	return holdConnection(ctx)
}

// holdConnection holds one of the database's connections for two minutes,
// as a long transaction or a slow cursor does.
func holdConnection(ctx context.Context) error {
	for _, err := range db.Cursor[int](ctx, "select 1") {
		if err != nil {
			return err
		}
		time.Sleep(2 * time.Minute)
	}

	return nil
}

var testJobs = []any{noteJob{}, retriedJob{}, triedJob{}, waitingJob{}, optionsJob{}, uploadJob{}, slowJob{}, numberJob{}, debouncedJob{}, guardedJob{}, batchNotes{}, chainNotes{}, pollJob{}, limitedJob{}, briefLimitedJob{}, holdingJob{}}

func queueOptions(cfg *config.Config) laravel.Options {
	return laravel.Options{Config: cfg, Jobs: testJobs, Drivers: databaseDrivers}
}

// eachQueueDatabase runs test with an application whose default queue
// connection keeps its jobs in each database, with empty queue tables.
func eachQueueDatabase(t *testing.T, test func(t *testing.T, client *laraveltest.Client, conn *db.DB)) {
	t.Helper()

	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		test(t, laraveltest.New(t, queueOptions(cfg)), conn)
	})
}

// useQueueTables creates empty queue tables, and points cfg's default
// queue connection at them.
func useQueueTables(t *testing.T, cfg *config.Config, conn *db.DB) {
	t.Helper()
	createQueueTables(t, conn)
	cfg.Queue.Default = "database"
	jobs := cfg.Queue.Connections["database"]
	jobs.Table = "apptest_jobs"
	cfg.Queue.Connections["database"] = jobs
	cfg.Queue.Failed.Table = "apptest_failed_jobs"
	cfg.Queue.Batches = config.JobBatches{Table: "apptest_job_batches", JobsTable: "apptest_job_batch_jobs"}
}

func createQueueTables(t *testing.T, conn *db.DB) {
	t.Helper()
	ctx := t.Context()
	schema := conn.Schema()
	for _, table := range []string{"apptest_jobs", "apptest_failed_jobs", "apptest_job_batches", "apptest_job_batch_jobs"} {
		if err := schema.DropIfExists(ctx, table); err != nil {
			t.Fatal(err)
		}
	}
	tables := []struct {
		name   string
		define func(table *db.Blueprint)
	}{
		{"apptest_jobs", func(table *db.Blueprint) {
			table.ID()
			table.String("queue").Index()
			table.LongText("payload")
			table.Integer("attempts").Default(0)
			table.Timestamp("reserved_at").Nullable()
			table.Timestamp("available_at")
			table.Timestamp("created_at")
		}},
		{"apptest_failed_jobs", func(table *db.Blueprint) {
			table.ID()
			table.String("job_id").Length(36).Unique()
			table.String("connection")
			table.String("queue")
			table.LongText("payload")
			table.LongText("error")
			table.Timestamp("failed_at")
		}},
		{"apptest_job_batches", func(table *db.Blueprint) {
			table.String("id").Length(36).Primary()
			table.String("name").Nullable()
			table.Integer("total_jobs")
			table.Integer("pending_jobs")
			table.Integer("failed_jobs")
			table.LongText("options")
			table.Timestamp("created_at")
			table.Timestamp("cancelled_at").Nullable()
			table.Timestamp("finished_at").Nullable()
		}},
		{"apptest_job_batch_jobs", func(table *db.Blueprint) {
			table.String("batch_id").Length(36)
			table.String("job_id").Length(36)
			table.String("status").Length(16)
			table.Primary("batch_id", "job_id")
		}},
	}
	for _, table := range tables {
		if err := schema.Create(ctx, table.name, table.define); err != nil {
			t.Fatal(err)
		}
	}
}

func syncClient(t *testing.T) *laraveltest.Client {
	return laraveltest.New(t, queueOptions(laraveltest.Config()))
}

func TestTheSyncConnectionRunsAJobAndReturnsItsError(t *testing.T) {
	q := queue.From(syncClient(t).Context())
	key := noteKey(t)

	if _, err := q.Dispatch(t.Context(), noteJob{Key: key, Note: "first"}); err != nil {
		t.Fatal(err)
	}
	_, err := q.Dispatch(t.Context(), noteJob{Key: key, Note: "second", Fail: 1})
	if err == nil || err.Error() != "second failed" {
		t.Errorf("Dispatch returned %v, want the job's error", err)
	}

	want := []string{"first", "second", "failed: second failed"}
	if got := noted(key); !slices.Equal(got, want) {
		t.Errorf("noted %q, want %q", got, want)
	}
}

func TestDelaysReportsWhetherAConnectionsJobsWaitForAWorker(t *testing.T) {
	connections := map[string]queue.Connection{"inline": {Driver: queue.SyncDriver}, "later": {Driver: queue.DiscardDriver}}
	cfg := laraveltest.Config()
	cfg.App.Env = config.Production
	app, err := laravel.New(laravel.Options{Config: cfg, QueueConnections: connections})
	if err != nil {
		t.Fatal(err)
	}
	q := queue.From(app.Context(t.Context()))
	for connection, want := range map[string]bool{"": false, "sync": false, "inline": false, "later": true, "discard": true} {
		if got := q.Delays(connection); got != want {
			t.Errorf("Delays(%q) = %t, want %t", connection, got, want)
		}
	}

	inTests := queue.From(laraveltest.New(t, laravel.Options{QueueConnections: connections}).Context())
	if inTests.Delays("later") {
		t.Error(`Delays("later") = true in testing, want false: the job goes to the default, sync, connection`)
	}
}

func TestAJobTypeThatIsntListedDoesntDispatch(t *testing.T) {
	type unlisted struct{}
	_, err := queue.Dispatch(syncClient(t).Context(), unlisted{})
	if err == nil || !strings.Contains(err.Error(), "add laravel_test.unlisted{} to laravel.Options.Jobs") {
		t.Errorf("Dispatch returned %v, want an error that names the fix", err)
	}
}

// contextMiddlewareJob lists its middleware with a context, which Middleware
// doesn't take.
type contextMiddlewareJob struct{}

func (contextMiddlewareJob) Middleware(context.Context) []queue.Middleware { return nil }

func (contextMiddlewareJob) Handle(context.Context) error { return nil }

// batchFirstCatch takes the error before the batch, which Catch doesn't.
type batchFirstCatch struct{}

func (batchFirstCatch) Catch(context.Context, error, *queue.Batch) error { return nil }

func TestQueueConfigurationMistakesStopTheApplication(t *testing.T) {
	cfg := laraveltest.Config()
	cfg.Queue.Default = "database"
	cfg.Queue.Connections["beanstalkd"] = config.QueueConnection{Driver: "beanstalkd"}
	cfg.Queue.Connections["exports"] = config.QueueConnection{Driver: "sqs", Queue: "exports", SQS: config.SQS{Overflow: true, OverflowStore: "dynamo"}}

	_, err := laravel.New(laravel.Options{Config: cfg, Jobs: []any{noteJob{}, struct{ Name string }{}, contextMiddlewareJob{}, batchFirstCatch{}}})
	for _, want := range []string{
		"QUEUE_CONNECTION is set to database, but the application has no database",
		`the queue connection beanstalkd has the driver "beanstalkd"`,
		"isn't a job or a callback",
		"the method laravel_test.contextMiddlewareJob.Middleware has the wrong signature: it takes no arguments",
		"the method laravel_test.batchFirstCatch.Catch has the wrong signature: it takes (ctx context.Context, err error) or (ctx context.Context, batch *queue.Batch, err error)",
		`the exports queue connection's OverflowStore can't be used: laravel: cache.Use is given "dynamo", which isn't a cache store`,
	} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("New returned %v, want an error containing %q", err, want)
		}
	}
}

func TestTheSQSConnectionsReadTheirOverflowStoreFromTheEnvironment(t *testing.T) {
	queues := config.FromEnv(config.NewEnv(map[string]string{
		"SQS_OVERFLOW_ENABLED":                "true",
		"SQS_OVERFLOW_STORE":                  "redis",
		"CLOUD_QUEUE_OVERFLOW_ENABLED":        "true",
		"CLOUD_QUEUE_OVERFLOW_STORE":          "database",
		"LARAVEL_CLOUD_MANAGED_QUEUES_CONFIG": `{"connection":{"region":"us-east-2","queue":"default"}}`,
	})).Queue.Connections
	if got := queues["sqs"].SQS; !got.Overflow || got.OverflowStore != "redis" {
		t.Errorf("the sqs connection's overflow is %t in %q, want true in redis", got.Overflow, got.OverflowStore)
	}
	if got := queues["cloud"].SQS; !got.Overflow || got.OverflowStore != "database" {
		t.Errorf("the cloud connection's overflow is %t in %q, want true in database", got.Overflow, got.OverflowStore)
	}

	described := config.FromEnv(config.NewEnv(map[string]string{
		"LARAVEL_CLOUD_MANAGED_QUEUES_CONFIG": `{"connection":{"overflow":{"enabled":true,"store":"redis"}}}`,
	})).Queue.Connections["cloud"].SQS
	if !described.Overflow || described.OverflowStore != "redis" {
		t.Errorf("Laravel Cloud's description gave an overflow of %t in %q, want true in redis", described.Overflow, described.OverflowStore)
	}
}

// appServices are a test application's own services, which record what
// its handlers and jobs did with them.
type appServices struct {
	mu   sync.Mutex
	done []string
}

func (s *appServices) record(what string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = append(s.done, what)
}

// appServicesFrom is the application's services.From.
func appServicesFrom(ctx context.Context) *appServices {
	return laravel.ServicesOf[*appServices](ctx)
}

func (s *appServices) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.done)
}

// chargeJob charges its invoice through the application's services.
type chargeJob struct{ Invoice string }

func (j chargeJob) Handle(ctx context.Context) error {
	appServicesFrom(ctx).record("charged " + j.Invoice)
	return nil
}

// servicesClient builds an application with services s, whose POST
// /api/charge records the request through the services and dispatches a
// chargeJob.
func servicesClient(t *testing.T, cfg *config.Config, s *appServices) *laraveltest.Client {
	charge := func(r *web.Request) *web.Response {
		appServicesFrom(r).record("requested")
		if _, err := queue.Dispatch(r, chargeJob{Invoice: "1"}); err != nil {
			return web.Fail(err)
		}

		return web.NoContent()
	}

	return laraveltest.New(t, laravel.Options{
		Config:   cfg,
		Drivers:  databaseDrivers,
		Jobs:     []any{chargeJob{}},
		Services: func(*config.Env, *laravel.App) any { return s },
		Routes: laravel.Routes{API: func(route *routing.Router, _ *config.Config) {
			route.Post("/charge", charge)
		}},
	})
}

func TestHandlersAndJobsReachTheirOwnApplicationsServices(t *testing.T) {
	ours, theirs := &appServices{}, &appServices{}
	client := servicesClient(t, laraveltest.Config(), ours)
	other := servicesClient(t, laraveltest.Config(), theirs)

	client.PostJSON("/api/charge", nil).AssertNoContent()
	client.PostJSON("/api/charge", nil).AssertNoContent()
	other.PostJSON("/api/charge", nil).AssertNoContent()

	if got, want := ours.recorded(), []string{"requested", "charged 1", "requested", "charged 1"}; !slices.Equal(got, want) {
		t.Errorf("our services recorded %q, want %q", got, want)
	}
	if got, want := theirs.recorded(), []string{"requested", "charged 1"}; !slices.Equal(got, want) {
		t.Errorf("the other application's services recorded %q, want %q", got, want)
	}
}

func TestTheWorkersJobsReachTheApplicationsServices(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		s := &appServices{}
		client := servicesClient(t, cfg, s)

		client.PostJSON("/api/charge", nil).AssertNoContent()
		if got := s.recorded(); !slices.Equal(got, []string{"requested"}) {
			t.Fatalf("the services recorded %q before the worker ran", got)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		if got, want := s.recorded(), []string{"requested", "charged 1"}; !slices.Equal(got, want) {
			t.Errorf("the services recorded %q, want %q", got, want)
		}
	})
}

func TestTheWorkersDebugLogShowsTheQueriesThatClaimAJobAndNotEveryPoll(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		cfg.Cache.Store = "database"
		logs := &lockedBuffer{}
		options := queueOptions(cfg)
		options.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		client := laraveltest.New(t, options)

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if strings.Contains(logs.String(), "msg=query") {
			t.Errorf("a worker that found no job logged queries:\n%s", logs)
		}

		if _, err := queue.Dispatch(client.Context(), noteJob{Key: t.Name(), Note: "claimed"}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if !strings.Contains(logs.String(), `sql="update `) {
			t.Errorf("the worker didn't log the query that claimed the job:\n%s", logs)
		}
		client.AssertDatabaseCount("apptest_jobs", 0)
	})
}

func TestTheWorkerRunsTheJobsOnADatabaseQueue(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		ids, err := queue.Bulk(client.Context(), noteJob{Key: key, Note: "a"}, noteJob{Key: key, Note: "b"}, noteJob{Key: key, Note: "c"})
		if err != nil || len(ids) != 3 {
			t.Fatalf("Bulk returned %v, %v", ids, err)
		}
		if got := noted(key); len(got) != 0 {
			t.Fatalf("the jobs ran at dispatch: %q", got)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful().
			AssertErrorOutputContains("Processing jobs from `database:default`.").
			AssertErrorOutputContains("go.laravel.com_test.noteJob")

		if got := noted(key); !slices.Equal(got, []string{"a", "b", "c"}) {
			t.Errorf("the worker ran %q, want a, b, and c in order", got)
		}
		client.AssertDatabaseCount("apptest_jobs", 0)
	})
}

func TestDelayedBulkJobsWaitOutTheirDelay(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		if _, err := queue.Delay(time.Hour).Bulk(client.Context(), noteJob{Key: key, Note: "a"}, noteJob{Key: key, Note: "b"}); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); len(got) != 0 {
			t.Errorf("the worker ran %q before the delay passed", got)
		}

		client.Travel(time.Hour + time.Minute)
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); !slices.Equal(got, []string{"a", "b"}) {
			t.Errorf("the worker ran %q after the delay, want a and b", got)
		}
	})
}

func TestDelayUntilWaitsUntilATimeOnTheApplicationsClock(t *testing.T) {
	client := syncClient(t)
	fake := queuetest.New(client)
	now := time.Date(2030, time.March, 4, 9, 0, 0, 0, time.UTC)
	client.TravelTo(now)
	ctx := client.Context()

	if _, err := queue.DelayUntil(now.Add(2*time.Hour)).Dispatch(ctx, noteJob{Note: "later"}); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.DelayUntil(now.Add(-time.Hour)).Dispatch(ctx, noteJob{Note: "passed"}); err != nil {
		t.Fatal(err)
	}

	fake.AssertPushed(func(job queuetest.Job[noteJob]) bool { return job.Job.Note == "later" && job.Delay == 2*time.Hour })
	fake.AssertPushed(func(job queuetest.Job[noteJob]) bool { return job.Job.Note == "passed" && job.Delay == 0 })
}

func TestAJobLogsEachRetryAsAWarningAndOnlyItsLastFailureAsAnError(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		logs := &lockedBuffer{}
		options := queueOptions(cfg)
		options.Logger = slog.New(slog.NewTextHandler(logs, nil))
		client := laraveltest.New(t, options)
		if _, err := queue.Dispatch(client.Context(), triedJob{Key: noteKey(t), Tries: 3}); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		var warned, reported int
		for line := range strings.Lines(logs.String()) {
			if !strings.Contains(line, "the service timed out") {
				continue
			}
			switch {
			case strings.Contains(line, "level=WARN") && strings.Contains(line, "will be retried"):
				warned++
			case strings.Contains(line, "level=ERROR"):
				reported++
			}
		}
		if warned != 2 || reported != 1 {
			t.Errorf("logged %d warnings and %d errors with the job's error, want 2 and 1:\n%s", warned, reported, logs)
		}
	})
}

func TestAJobThatRunsOutOfItsRetryForKeepsItsLastError(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		client.TravelTo(time.Date(2030, time.March, 4, 9, 0, 0, 0, time.UTC))
		job := optionsJob{Key: key, Options: queue.Options{RetryFor: time.Hour, Backoff: []time.Duration{40 * time.Minute}}}
		if _, err := queue.Dispatch(client.Context(), job); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		client.AssertDatabaseCount("apptest_failed_jobs", 0)

		client.Travel(41 * time.Minute)
		client.Command("queue:work --stop-when-empty").AssertSuccessful().AssertErrorOutputContains("has run out of its RetryFor, so it won't be retried: not yet")

		client.AssertDatabaseCount("apptest_failed_jobs", 1)
		client.AssertDatabaseHas("apptest_failed_jobs", db.Values{"error": "queue: go.laravel.com_test.optionsJob has run out of its RetryFor, so it won't be retried: not yet"})
	})
}

func TestRetryForCountsOnTheApplicationsClock(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		client.TravelTo(time.Date(2030, time.March, 4, 9, 0, 0, 0, time.UTC))
		if _, err := queue.Dispatch(client.Context(), pollJob{Key: key}); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		client.Travel(30 * time.Minute)
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		client.AssertDatabaseCount("apptest_failed_jobs", 0)

		client.Travel(31 * time.Minute)
		client.Command("queue:work --stop-when-empty").AssertSuccessful().AssertErrorOutputContains("has run past its RetryFor")

		if got := noted(key); len(got) != 2 {
			t.Errorf("the job polled %d times, want 2 within its hour", len(got))
		}
		client.AssertDatabaseCount("apptest_failed_jobs", 1)
	})
}

func TestARateLimitedJobWaitsForTheLimitUntilItsRetryForEnds(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		q := queue.From(client.Context())
		if _, err := queue.Bulk(client.Context(), limitedJob{Key: key}, limitedJob{Key: key}); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful().
			AssertErrorOutputContains("limitedJob released").
			AssertErrorOutputMissing("Too Many Attempts")

		if got := noted(key); len(got) != 1 {
			t.Errorf("the jobs ran %d times, want once within the limit", len(got))
		}
		client.AssertDatabaseCount("apptest_failed_jobs", 0)
		sizes, ok, err := q.Sizes(t.Context(), "database", "default")
		if err != nil || !ok || sizes != (queue.Sizes{Delayed: 1}) {
			t.Errorf("Sizes returned %+v, %t, %v, want the limited job waiting for the limit", sizes, ok, err)
		}

		brief := key + "-brief"
		if _, err := queue.Bulk(client.Context(), briefLimitedJob{limitedJob{Key: brief}}, briefLimitedJob{limitedJob{Key: brief}}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful().AssertErrorOutputContains("briefLimitedJob failed")
		client.AssertDatabaseHas("apptest_failed_jobs", db.Values{"error": "queue: go.laravel.com_test.briefLimitedJob has run out of its RetryFor, so it won't be retried: Too Many Attempts."})
		if got := noted(brief); len(got) != 1 {
			t.Errorf("the brief jobs ran %d times, want once", len(got))
		}

		quiet := key + "-quiet"
		if _, err := queue.Bulk(client.Context(), briefLimitedJob{limitedJob{Key: quiet}}, briefLimitedJob{limitedJob{Key: quiet}}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty --quiet").AssertSuccessful().AssertNoOutput()
		if got := noted(quiet); len(got) != 1 {
			t.Errorf("the quiet jobs ran %d times, want once", len(got))
		}
	})
}

func TestAnAttemptOverItsRateLimitIsReleasedAsTheWorkerReleasesIt(t *testing.T) {
	client := laraveltest.New(t, laravel.Options{Jobs: testJobs})
	job := limitedJob{Key: t.Name()}

	client.Attempt(job).AssertSucceeded()
	limited := client.Attempt(job).AssertReleased()
	if limited.Delay <= 0 || limited.Delay > time.Minute {
		t.Errorf("the job was released for %s, want the rate limit's wait of up to a minute", limited.Delay)
	}

	brief := briefLimitedJob{limitedJob{Key: t.Name() + "-brief"}}
	client.Attempt(brief).AssertSucceeded()
	if client.Attempt(brief).AssertFailed().Retryable {
		t.Error("the attempt past its RetryFor is Retryable, but the worker fails it for good")
	}
}

func TestTheDatabaseDriverKeepsTheDriverContract(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		createQueueTables(t, conn)
		queuetest.TestDriver(t, queue.NewDatabaseDriver(conn, "apptest_jobs"))
	})
}

func TestAJobRetriesThenFailsForGoodAndQueueRetryRunsItAgain(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		id, err := queue.Dispatch(client.Context(), retriedJob{Key: key, Fail: 3})
		if err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful().
			AssertErrorOutputContains("retriedJob retrying").
			AssertErrorOutputContains("retriedJob failed").
			AssertErrorOutputContains("the service timed out")

		if got := noted(key); !slices.Equal(got, []string{"ran", "ran", "ran", "failed"}) {
			t.Errorf("noted %q, want three runs and the Failed method", got)
		}
		client.AssertDatabaseCount("apptest_jobs", 0)
		client.AssertDatabaseHas("apptest_failed_jobs", db.Values{"job_id": string(id), "connection": "database", "queue": "default", "error": "the service timed out"})

		client.Command("queue:failed").AssertSuccessful().AssertOutputContains(string(id))
		client.Command("queue:retry all").AssertSuccessful().AssertErrorOutputContains(fmt.Sprintf("Failed job `%s` retried.", id))
		client.AssertDatabaseCount("apptest_failed_jobs", 0)

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); len(got) != 5 || got[4] != "ran" {
			t.Errorf("noted %q, want the retry to run the job with all its tries", got)
		}
		client.AssertDatabaseCount("apptest_jobs", 0)
		client.Command("queue:retry " + string(id)).AssertFailed().AssertErrorOutputContains(fmt.Sprintf("no failed job has the ID `%s`", id))
	})
}

func TestEachJobRunsWithItsOwnValuesOptions(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		once, thrice := key+"/once", key+"/thrice"
		if _, err := queue.Bulk(client.Context(), triedJob{Key: once, Tries: 1}, triedJob{Key: thrice, Tries: 3}); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := len(noted(once)); got != 1 {
			t.Errorf("the job with 1 try ran %d times", got)
		}
		if got := len(noted(thrice)); got != 3 {
			t.Errorf("the job with 3 tries ran %d times", got)
		}
	})
}

func TestAJobCarriesOptionsWithLengthsOfTimeInItsFields(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		q := queue.From(client.Context())
		job := optionsJob{Key: key, Options: queue.Options{Tries: 2, Backoff: []time.Duration{time.Hour}, Timeout: time.Minute}}
		if _, err := q.Dispatch(t.Context(), job); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		if got := noted(key); len(got) != 1 {
			t.Errorf("the job ran %d times, want once before its backoff", len(got))
		}
		sizes, ok, err := q.Sizes(t.Context(), "database", "default")
		if err != nil || !ok || sizes != (queue.Sizes{Delayed: 1}) {
			t.Errorf("Sizes returned %+v, %t, %v, want one delayed job", sizes, ok, err)
		}
	})
}

func TestQueueFlushCountsHoursOnTheApplicationsClock(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		if _, err := queue.Dispatch(client.Context(), retriedJob{Key: noteKey(t), Fail: 3}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		client.Travel(23 * time.Hour)
		client.Command("queue:flush --hours=24").AssertSuccessful()
		client.AssertDatabaseCount("apptest_failed_jobs", 1)

		client.Travel(2 * time.Hour)
		client.Command("queue:flush --hours=24").AssertSuccessful()
		client.AssertDatabaseCount("apptest_failed_jobs", 0)
	})
}

func TestAFailedJobWaitsOutItsBackoff(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		q := queue.From(client.Context())
		if _, err := q.Dispatch(t.Context(), waitingJob{Key: key}); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful().AssertErrorOutputContains("waitingJob retrying")

		if got := noted(key); len(got) != 1 {
			t.Errorf("the job ran %d times, want once before its backoff", len(got))
		}
		sizes, ok, err := q.Sizes(t.Context(), "database", "default")
		if err != nil || !ok || sizes != (queue.Sizes{Delayed: 1}) {
			t.Errorf("Sizes returned %+v, %t, %v, want one delayed job", sizes, ok, err)
		}
	})
}

func TestEachJobRunsOnceWhenWorkersRace(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		jobs := make([]any, 30)
		for i := range jobs {
			jobs[i] = noteJob{Key: key, Note: fmt.Sprint(i)}
		}
		if _, err := queue.Bulk(client.Context(), jobs...); err != nil {
			t.Fatal(err)
		}

		var workers sync.WaitGroup
		for range 3 {
			workers.Go(func() { client.Command("queue:work --stop-when-empty --concurrency=3").AssertSuccessful() })
		}
		workers.Wait()

		got := noted(key)
		slices.Sort(got)
		want := make([]string, 30)
		for i := range want {
			want[i] = fmt.Sprint(i)
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("the workers ran %q, want each job once", got)
		}
	})
}

func TestAJobKeepsItsReservationWhileJobsHoldEveryConnection(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		key := noteKey(t)
		outlastTheLease(t, queueOptions(cfg), func(ctx context.Context) error {
			_, err := queue.Bulk(ctx, holdingJob{Key: key}, holdingJob{Key: key}, holdingJob{Key: key})
			return err
		})

		if got := noted(key); len(got) != 3 {
			t.Errorf("the 3 jobs ran %d times, want each once", len(got))
		}
		assertCount(t, conn, "apptest_failed_jobs", 0)
		assertCount(t, conn, "apptest_jobs", 0)
	})
}

// outlastTheLease runs a worker as busy as its database's pool is large,
// on the jobs that dispatch queues, which each hold a connection past
// several heartbeats. Once their leases would have lapsed, another
// application, as another process is, recovers any workflow run whose
// lease lapsed and works any job it can.
func outlastTheLease(t *testing.T, options laravel.Options, dispatch func(ctx context.Context) error) {
	t.Helper()
	options.Config.Database.MaxConnections = 3

	synctest.Test(t, func(t *testing.T) {
		busy, other := bubbledApp(t, options), bubbledApp(t, options)
		if err := dispatch(busy.Context(t.Context())); err != nil {
			t.Fatal(err)
		}

		var working sync.WaitGroup
		working.Go(func() { call(t, busy, "queue:work", "--stop-when-empty", "--concurrency=3") })
		time.Sleep(queue.Lease + 30*time.Second)
		call(t, other, "workflow:recover")
		call(t, other, "queue:work", "--stop-when-empty")
		working.Wait()
	})
}

// bubbledApp returns an application whose pools belong to the synctest
// bubble it's made in.
func bubbledApp(t *testing.T, options laravel.Options) *laravel.App {
	t.Helper()
	options.Logger = slog.New(slog.NewTextHandler(t.Output(), nil))
	app, err := laravel.New(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })

	return app
}

// call runs a command on app without listening for signals, which a
// synctest bubble can't.
func call(t *testing.T, app *laravel.App, args ...string) {
	var output lockedBuffer
	if err := app.Call(t.Context(), console.New(nil, &output, &output), args...); err != nil {
		t.Errorf("%s: %v\n%s", strings.Join(args, " "), err, output.String())
	}
}

func assertCount(t *testing.T, conn *db.DB, table string, want int) {
	t.Helper()
	if got, err := db.Table(table).On(conn).Count(t.Context()); got != want || err != nil {
		t.Errorf("%s has %d rows, %v, want %d", table, got, err, want)
	}
}

func TestAPausedQueueKeepsItsJobsUntilItContinues(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		if _, err := queue.Dispatch(client.Context(), noteJob{Key: key, Note: "ran"}); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:pause database:default").AssertSuccessful().AssertErrorOutputContains("Queue `database:default` paused.")
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); len(got) != 0 {
			t.Fatalf("a paused queue's job ran: %q", got)
		}

		client.Command("queue:continue default").AssertSuccessful().AssertErrorOutputContains("Queue `database:default` resumed.")
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); !slices.Equal(got, []string{"ran"}) {
			t.Errorf("noted %q, want the job to run once the queue continues", got)
		}
	})
}

func TestQueueCommandsReportWhatTheyCouldNotDo(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		client := laraveltest.New(t, queueOptions(cfg))

		client.Command("queue:prune-batches --cancelled=1").AssertSuccessful().
			AssertErrorOutputContains("No finished batches found.\nNo cancelled batches found.\n").
			AssertErrorOutputMissing("unfinished")
		client.Command("queue:pause").AssertExitCode(2).
			AssertErrorOutputContains("missing required argument `<QUEUE>`\n\nUsage: ")
		client.Command("queue:pause default --all").AssertExitCode(2).
			AssertErrorOutputContains("give a queue or `--all`, not both\n\nUsage: ")
		client.Command("queue:work --concurrency=0").AssertExitCode(2).
			AssertErrorOutputContains("invalid value `0` for `--concurrency`\nexpected a number from 1 to 65535")

		cfg.Queue.Failed.Discard = true
		discarding := laraveltest.New(t, queueOptions(cfg))
		for _, command := range []string{"queue:retry 7", "queue:forget 7", "queue:retry-batch 7"} {
			discarding.Command(command).AssertExitCode(1).AssertErrorOutputContains("failed jobs aren't kept; ")
		}
		for _, command := range []string{"queue:failed", "queue:flush"} {
			discarding.Command(command).AssertSuccessful().AssertErrorOutputContains("Failed jobs aren't kept. ")
		}
	})
}

func TestARestartSignalStopsTheWorker(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		done := make(chan *laraveltest.CommandResult)
		go func() { done <- client.Command("queue:work --sleep=0") }()

		time.Sleep(100 * time.Millisecond)
		client.Command("queue:restart").AssertSuccessful().AssertErrorOutputContains("Restart signal sent.")

		select {
		case result := <-done:
			result.AssertSuccessful().AssertErrorOutputContains("Restart signal received.")
		case <-time.After(5 * time.Second):
			t.Fatal("the worker didn't stop after queue:restart")
		}
	})
}

func TestOnlyTheLatestDebouncedDispatchRuns(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		q := queue.From(client.Context())
		for n := 1; n <= 3; n++ {
			if _, err := q.Dispatch(t.Context(), debouncedJob{Key: key, Post: 7, N: n}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := q.Dispatch(t.Context(), debouncedJob{Key: key, Post: 8, N: 1}); err != nil {
			t.Fatal(err)
		}
		client.AssertDatabaseCount("apptest_jobs", 4)

		// The jobs wait out their debounce first.
		if _, err := db.Table("apptest_jobs").On(conn).Update(t.Context(), db.Values{"available_at": time.Now()}); err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful().AssertErrorOutputContains("debouncedJob debounced")

		got := noted(key)
		slices.Sort(got)
		if want := []string{"post 7 dispatch 3", "post 8 dispatch 1"}; !slices.Equal(got, want) {
			t.Errorf("noted %q, want only each post's latest dispatch", got)
		}
	})
}

func TestDebouncedBatchMembersFinishWithoutRunningTheirChain(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		ctx, key := client.Freeze().Context(), noteKey(t)
		id, err := queue.NewBatch(
			queue.NewChain(debouncedJob{Key: key, Post: 7, N: 1}, noteJob{Key: key, Note: "superseded chain"}),
			debouncedJob{Key: key, Post: 7, N: 2},
		).Finally(batchNotes{Key: key}).Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		client.Travel(2 * time.Second)
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if want := []string{"post 7 dispatch 2", "finally cancelled=false"}; !slices.Equal(noted(key), want) {
			t.Errorf("batch %s noted %q, want %q", id, noted(key), want)
		}
	})
}

func TestAChainRunsInOrderAndStopsAtAFailure(t *testing.T) {
	q := queue.From(syncClient(t).Context())
	key := noteKey(t)

	_, err := q.Chain(noteJob{Key: key, Note: "one"}, numberJob{Key: key, Chain: true}, noteJob{Key: key, Note: "three"}).Dispatch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"one", "run 1", "prepended", "three", "appended"}; !slices.Equal(noted(key), want) {
		t.Errorf("noted %q, want %q", noted(key), want)
	}

	key = noteKey(t) + "/failing"
	_, err = q.Chain(noteJob{Key: key, Note: "one", Fail: 1}, noteJob{Key: key, Note: "two"}).Catch(chainNotes{Key: key}).Dispatch(t.Context())
	if err == nil {
		t.Error("Dispatch returned nil, want the first job's error")
	}
	if want := []string{"one", "chain catch: one failed", "failed: one failed"}; !slices.Equal(noted(key), want) {
		t.Errorf("noted %q, want %q", noted(key), want)
	}
}

// queuedGroups returns the message group and deduplication ID of each job
// in the jobs table, as group/id, in the order the jobs were pushed.
func queuedGroups(t *testing.T, conn *db.DB) []string {
	t.Helper()
	payloads, err := db.Table("apptest_jobs").On(conn).OrderBy("id").Pluck[string](t.Context(), "payload")
	if err != nil {
		t.Fatal(err)
	}
	groups := make([]string, len(payloads))
	for i, payload := range payloads {
		var p struct {
			Group           string `json:"group"`
			DeduplicationID string `json:"deduplication_id"`
		}
		if err := json.Unmarshal([]byte(payload), &p); err != nil {
			t.Fatal(err)
		}
		groups[i] = p.Group + "/" + p.DeduplicationID
	}

	return groups
}

func TestEveryJobOfAChainJoinsItsMessageGroup(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		_, err := queue.OnGroup("customer-7").DeduplicationID("order-1").
			Chain(noteJob{Key: key, Note: "one"}, queue.NewBatch(noteJob{Key: key, Note: "batched"}), noteJob{Key: key, Note: "last"}).
			Dispatch(client.Context())
		if err != nil {
			t.Fatal(err)
		}

		var got []string
		for range 3 {
			got = append(got, queuedGroups(t, conn)...)
			client.Command("queue:work --stop-when-empty --max-jobs 1").AssertSuccessful()
		}
		if want := []string{"customer-7/order-1", "customer-7/", "customer-7/"}; !slices.Equal(got, want) {
			t.Errorf("the chain's jobs were pushed as %q, want each in the chain's group, and the deduplication ID on the first only", got)
		}
		if want := []string{"one", "batched", "last"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q, want %q", noted(key), want)
		}
	})
}

func TestADeduplicationIDNamesOneJob(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		ctx, key := client.Context(), noteKey(t)
		dedup := queue.DeduplicationID("import-7")

		_, err := dedup.Bulk(ctx, noteJob{Key: key, Note: "a"}, noteJob{Key: key, Note: "b"})
		if err == nil || !strings.Contains(err.Error(), "dispatch each job with an ID of its own") {
			t.Errorf("Bulk returned %v, want an error, since a FIFO queue keeps only the first job with the ID", err)
		}
		_, err = dedup.Batch(noteJob{Key: key, Note: "a"}, noteJob{Key: key, Note: "b"}).Dispatch(ctx)
		if err == nil || !strings.Contains(err.Error(), "dispatch each job with an ID of its own") {
			t.Errorf("the batch's Dispatch returned %v, want an error", err)
		}
		_, err = dedup.Chain(queue.NewBatch(noteJob{Key: key, Note: "a"}, noteJob{Key: key, Note: "b"}), noteJob{Key: key, Note: "c"}).Dispatch(ctx)
		if err == nil || !strings.Contains(err.Error(), "dispatch each job with an ID of its own") {
			t.Errorf("the chain's Dispatch returned %v, want an error, since its first step is a batch of two", err)
		}
		if got := queuedGroups(t, conn); len(got) > 0 {
			t.Errorf("the jobs were pushed as %q, want none pushed", got)
		}

		if _, err := dedup.Bulk(ctx, noteJob{Key: key, Note: "alone"}); err != nil {
			t.Errorf("Bulk of one job returned %v, want it pushed with the ID", err)
		}
		if got, want := queuedGroups(t, conn), []string{"/import-7"}; !slices.Equal(got, want) {
			t.Errorf("the job was pushed as %q, want %q", got, want)
		}
	})
}

func TestAChainContinuesOnTheWorker(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		key := noteKey(t)
		_, err := queue.NewChain(noteJob{Key: key, Note: "one"}, queue.NewBatch(noteJob{Key: key, Note: "batched"}), noteJob{Key: key, Note: "last"}).
			Dispatch(client.Context())
		if err != nil {
			t.Fatal(err)
		}
		client.AssertDatabaseCount("apptest_jobs", 1)

		client.Command("queue:work --stop-when-empty").AssertSuccessful()

		if want := []string{"one", "batched", "last"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q, want %q", noted(key), want)
		}
	})
}

func TestABatchOfEmptyChainsFinishesAndContinues(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		ctx := client.Context()

		key := noteKey(t) + "/callbacks"
		var none []noteJob
		id, err := queue.NewBatch(queue.NewChain(none), queue.NewChain()).
			Then(batchNotes{Key: key}).Finally(batchNotes{Key: key}).Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"then 0/0", "finally cancelled=false"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q, want %q", noted(key), want)
		}
		batch, ok, err := queue.From(ctx).FindBatch(ctx, id)
		if err != nil || !ok || !batch.Finished() {
			t.Errorf("FindBatch returned %+v, %t, %v, want a finished batch", batch, ok, err)
		}

		key = noteKey(t) + "/chain"
		_, err = queue.NewChain(
			queue.NewBatch(queue.NewChain(none)),
			noteJob{Key: key, Note: "after"},
		).Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if want := []string{"after"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q, want %q", noted(key), want)
		}
	})
}

func TestABatchCallsItsCallbacksAsItsJobsEnd(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		ctx := client.Context()
		q := queue.From(ctx)

		key := noteKey(t) + "/succeeds"
		id, err := queue.NewBatch(noteJob{Key: key, Note: "a"}, queue.NewChain(noteJob{Key: key, Note: "b"}, noteJob{Key: key, Note: "c"})).
			Name("Import").Then(batchNotes{Key: key}).Catch(batchNotes{Key: key}).Finally(batchNotes{Key: key}).Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if want := []string{"a", "b", "c", "then 3/3", "finally cancelled=false"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q, want %q", noted(key), want)
		}
		batch, ok, err := q.FindBatch(ctx, id)
		if err != nil || !ok || batch.Name != "Import" || batch.Progress() != 100 || !batch.Finished() {
			t.Errorf("FindBatch returned %+v, %t, %v, want a finished batch", batch, ok, err)
		}
		encoded, err := json.Marshal(batch)
		if err != nil || !strings.Contains(string(encoded), fmt.Sprintf(`"processed_jobs":%d,"progress":100`, batch.TotalJobs)) {
			t.Errorf("the batch encodes as %s, %v, want its processed jobs and progress", encoded, err)
		}

		key = noteKey(t) + "/fails"
		id, err = q.Batch(noteJob{Key: key, Note: "a", Fail: 1}, noteJob{Key: key, Note: "b"}).
			Then(batchNotes{Key: key}).Catch(batchNotes{Key: key}).Finally(batchNotes{Key: key}).Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if want := []string{"a", "catch 1 failed: a failed", "failed: a failed", "finally cancelled=true"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q, want the cancelled batch to skip b and never call then", noted(key))
		}
		batch, _, _ = q.FindBatch(ctx, id)
		if batch == nil || !batch.Cancelled() || batch.FailedJobs != 1 {
			t.Errorf("FindBatch returned %+v, want a cancelled batch with one failed job", batch)
		}
		client.Command("queue:retry-batch " + string(id)).AssertFailed()
	})
}

func TestABatchThatAllowsFailuresSucceedsOnceItsFailedJobsAreRetried(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		q := queue.From(client.Context())
		key := noteKey(t)
		id, err := q.Batch(noteJob{Key: key, Note: "a", Fail: 1}, noteJob{Key: key, Note: "b"}).
			AllowFailures().Then(batchNotes{Key: key}).Finally(batchNotes{Key: key}).Dispatch(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		other := key + "/other"
		otherID, err := q.Batch(noteJob{Key: other, Note: "c", Fail: 1}).AllowFailures().Then(batchNotes{Key: other}).Dispatch(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if want := []string{"a", "failed: a failed", "b", "finally cancelled=false"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q, want b to run despite a's failure", noted(key))
		}

		client.Command("queue:retry-batch " + string(id) + " " + string(otherID)).AssertSuccessful().
			AssertErrorOutputContains("1 failed job of batch `" + string(id) + "` retried.").
			AssertErrorOutputContains("1 failed job of batch `" + string(otherID) + "` retried.")
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		got := noted(key)
		if want := []string{"a", "then 2/2"}; !slices.Equal(got[4:], want) {
			t.Errorf("noted %q after the retry, want then to run once the retry succeeds", got)
		}
		if got := noted(other); !slices.Contains(got, "then 1/1") {
			t.Errorf("noted %q for the other batch, want its then once its retry succeeds", got)
		}
	})
}

func TestJobMiddlewareWrapsHandleInOrder(t *testing.T) {
	cfg := laraveltest.Config()
	cfg.App.Name = "Podcasts"
	ctx := laraveltest.New(t, queueOptions(cfg)).Context()
	key := noteKey(t)
	if _, err := queue.From(ctx).Dispatch(t.Context(), guardedJob{Key: key}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"middleware for Podcasts", "before outer", "before inner", "handle", "after inner", "after outer"}; !slices.Equal(noted(key), want) {
		t.Errorf("noted %q, want %q", noted(key), want)
	}

	queuetest.Attempt(t, ctx, guardedJob{Key: key + "/skipped", Skip: true}).AssertDeleted()
	if want := []string{"middleware for Podcasts", "before outer", "after outer"}; !slices.Equal(noted(key+"/skipped"), want) {
		t.Errorf("noted %q, want the middleware to skip handle", noted(key+"/skipped"))
	}
}

func TestAttemptReportsHowAJobEnded(t *testing.T) {
	ctx := syncClient(t).Context()

	queuetest.Attempt(t, ctx, uploadJob{Uploaded: true}).AssertSucceeded()
	queuetest.Attempt(t, ctx, uploadJob{}).AssertReleasedAfter(30 * time.Second)
	queuetest.Attempt(t, ctx, uploadJob{Gone: true}).AssertDeleted()

	result := queuetest.Attempt(t, ctx, slowJob{}).AssertFailed()
	if _, ok := errors.AsType[*queue.TimeoutError](result.Err); !ok {
		t.Errorf("the slow job failed with %v, want a timeout", result.Err)
	}

	key := noteKey(t)
	result = queuetest.Attempt(t, ctx, numberJob{Key: key, Chain: true}, queuetest.Number(3)).AssertSucceeded().AssertChained(noteJob{}, noteJob{})
	if want := []any{noteJob{Key: key, Note: "prepended"}, noteJob{Key: key, Note: "appended"}}; !slices.Equal(result.Chained, want) {
		t.Errorf("Chained = %v, want %v", result.Chained, want)
	}
	if want := []string{"run 3"}; !slices.Equal(noted(key), want) {
		t.Errorf("noted %q, want the attempt's number without running the chain", noted(key))
	}
}

// dispatchCommand is the command dispatch:check, which runs a test's
// function with the command's context.
type dispatchCommand func(ctx context.Context) error

func (dispatchCommand) Name() string        { return "dispatch:check" }
func (dispatchCommand) Description() string { return "Run a test's function with a command's context" }

func (run dispatchCommand) Run(ctx context.Context, _ *console.Console) error {
	return run(ctx)
}

func TestTheFakeRecordsJobsWithoutRunningThem(t *testing.T) {
	key := noteKey(t)
	options := queueOptions(laraveltest.Config())
	options.Commands = []laravel.Command{dispatchCommand(func(ctx context.Context) error {
		_, err := queue.OnQueue("podcasts").Delay(10*time.Minute).Dispatch(ctx, noteJob{Key: key, Note: "queued"})

		return err
	})}
	client := laraveltest.New(t, options)
	fake := queuetest.New(client, queuetest.Except(uploadJob{}))
	ctx := client.Context()

	client.Command("dispatch:check").AssertSuccessful()
	if _, err := queue.NewChain(numberJob{Key: key}, noteJob{Key: key, Note: "next"}).Dispatch(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.OnQueue("imports").Batch(noteJob{Key: key, Note: "batched"}).Name("Import").Dispatch(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Dispatch(ctx, uploadJob{Gone: true}); err != nil {
		t.Fatal(err)
	}

	fake.AssertPushed(func(job queuetest.Job[noteJob]) bool {
		return job.Job.Note == "queued" && job.Queue == "podcasts" && job.Delay == 10*time.Minute
	})
	fake.AssertPushedTimes[noteJob](1)
	fake.AssertChained[numberJob](noteJob{})
	fake.AssertNotPushed[uploadJob]()
	fake.AssertBatched(func(batch queue.Batched) bool {
		return batch.Name == "Import" && batch.Queue == "imports" && len(batch.Jobs) == 1 && batch.Jobs[0] == noteJob{Key: key, Note: "batched"}
	})
	if got := noted(key); len(got) != 0 {
		t.Errorf("faked jobs ran: %q", got)
	}
}

func TestRetryingAFailedChainInABatchRevivesItsRemainingJobs(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		ctx := client.Context()
		key := noteKey(t)
		id, err := queue.NewBatch(
			queue.NewChain(noteJob{Key: key, Note: "a", Fail: 1}, noteJob{Key: key, Note: "b"}),
		).AllowFailures().Then(batchNotes{Key: key}).Finally(batchNotes{Key: key}).Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if want := []string{"a", "finally cancelled=false", "failed: a failed"}; !slices.Equal(noted(key), want) {
			t.Fatalf("noted %q before retry, want %q", noted(key), want)
		}

		client.Command("queue:retry-batch " + string(id)).AssertSuccessful()
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if want := []string{"a", "finally cancelled=false", "failed: a failed", "a", "b", "then 2/2", "finally cancelled=false"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q after retry, want b to run before then", noted(key))
		}
		batch, ok, err := queue.FindBatch(ctx, id)
		if err != nil || !ok || batch.PendingJobs != 0 || batch.FailedJobs != 0 || !batch.Finished() {
			t.Errorf("FindBatch returned %+v, %t, %v, want a finished batch with 0 pending and 0 failed", batch, ok, err)
		}
	})
}

func TestABatchMemberAddingToItsChainCompletesOnSync(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		cfg.Queue.Default = "sync"
		client := laraveltest.New(t, queueOptions(cfg))
		ctx := client.Context()

		key := noteKey(t)
		id, err := queue.NewBatch(numberJob{Key: key, Chain: true}).
			Then(batchNotes{Key: key}).Finally(batchNotes{Key: key}).Dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if want := []string{"run 1", "prepended", "appended", "then 3/3", "finally cancelled=false"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q, want %q", noted(key), want)
		}
		batch, ok, err := queue.FindBatch(ctx, id)
		if err != nil || !ok || batch.TotalJobs != 3 || batch.PendingJobs != 0 || !batch.Finished() {
			t.Errorf("FindBatch returned %+v, %t, %v, want 3/3 finished", batch, ok, err)
		}
	})
}

func TestQueueTablesReadFromTheWriterWhenReplicasLag(t *testing.T) {
	dir := t.TempDir()
	writerURL := "sqlite://" + filepath.Join(dir, "writer.sqlite")
	replicaURL := "sqlite://" + filepath.Join(dir, "replica.sqlite")
	for _, u := range []string{writerURL, replicaURL} {
		conn, err := db.Open(db.Config{URL: u}, databaseDrivers...)
		if err != nil {
			t.Fatal(err)
		}
		createQueueTables(t, conn)
		_ = conn.Close()
	}

	cfg := laraveltest.Config()
	cfg.Database.URL = writerURL
	cfg.Database.ReadHosts = []string{replicaURL}
	cfg.Queue.Default = "database"
	jobs := cfg.Queue.Connections["database"]
	jobs.Table = "apptest_jobs"
	cfg.Queue.Connections["database"] = jobs
	cfg.Queue.Failed.Table = "apptest_failed_jobs"
	cfg.Queue.Batches = config.JobBatches{Table: "apptest_job_batches", JobsTable: "apptest_job_batch_jobs"}
	client := laraveltest.New(t, queueOptions(cfg))
	ctx := client.Context()
	q := queue.From(ctx)

	key := noteKey(t)
	id, err := queue.NewBatch(noteJob{Key: key, Note: "ok"}, noteJob{Key: key, Note: "boom", Fail: 1}).
		AllowFailures().Dispatch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sizes, ok, err := q.Sizes(ctx, "database", "default")
	if err != nil || !ok || sizes.Pending != 2 {
		t.Fatalf("Sizes returned %+v, %t, %v, want 2 pending from the writer", sizes, ok, err)
	}

	client.Command("queue:work --stop-when-empty").AssertSuccessful()
	if want := []string{"ok", "boom", "failed: boom failed"}; !slices.Equal(noted(key), want) {
		t.Errorf("noted %q, want %q", noted(key), want)
	}

	batch, found, err := queue.FindBatch(ctx, id)
	if err != nil || !found || batch.FailedJobs != 1 {
		t.Errorf("FindBatch returned %+v, %t, %v, want 1 failed job", batch, found, err)
	}
	failed, err := q.Failed().All(ctx)
	if err != nil || len(failed) != 1 {
		t.Errorf("Failed().All returned %d jobs, %v, want 1", len(failed), err)
	}
}

func TestDelayedBatchesWaitOutTheirDelay(t *testing.T) {
	eachQueueDatabase(t, func(t *testing.T, client *laraveltest.Client, conn *db.DB) {
		ctx := client.Context()
		key := noteKey(t)

		if _, err := queue.Delay(time.Hour).Batch(noteJob{Key: key, Note: "a"}, noteJob{Key: key, Note: "b"}).Dispatch(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := queue.Delay(time.Hour).Chain(queue.NewBatch(noteJob{Key: key, Note: "c"}), noteJob{Key: key, Note: "d"}).Dispatch(ctx); err != nil {
			t.Fatal(err)
		}

		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if got := noted(key); len(got) != 0 {
			t.Fatalf("delayed batch jobs ran early: %q", got)
		}

		client.Travel(time.Hour)
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if want := []string{"a", "b", "c", "d"}; !slices.Equal(noted(key), want) {
			t.Errorf("noted %q after delay, want %q", noted(key), want)
		}
	})
}

func TestAChainForARemovedConnectionFailsInsteadOfPanicking(t *testing.T) {
	dir := t.TempDir()
	dbURL := "sqlite://" + filepath.Join(dir, "queue.sqlite")
	conn, err := db.Open(db.Config{URL: dbURL}, databaseDrivers...)
	if err != nil {
		t.Fatal(err)
	}
	createQueueTables(t, conn)
	_ = conn.Close()

	makeConfig := func(withReports bool) *config.Config {
		cfg := laraveltest.Config()
		cfg.App.Env = config.Production
		cfg.Database.URL = dbURL
		cfg.Queue.Default = "database"
		jobs := cfg.Queue.Connections["database"]
		jobs.Table = "apptest_jobs"
		cfg.Queue.Connections["database"] = jobs
		if withReports {
			cfg.Queue.Connections["reports"] = jobs
		}
		cfg.Queue.Failed.Table = "apptest_failed_jobs"
		cfg.Queue.Batches = config.JobBatches{Table: "apptest_job_batches", JobsTable: "apptest_job_batch_jobs"}
		return cfg
	}

	key := noteKey(t)
	first := laraveltest.New(t, queueOptions(makeConfig(true)))
	if _, err := queue.OnConnection("reports").Chain(noteJob{Key: key, Note: "first"}, noteJob{Key: key, Note: "second"}).Dispatch(first.Context()); err != nil {
		t.Fatal(err)
	}

	second := laraveltest.New(t, queueOptions(makeConfig(false)))
	second.Command("queue:work --stop-when-empty").AssertSuccessful()
	failed, err := queue.From(second.Context()).Failed().All(second.Context())
	if err != nil || len(failed) != 1 || !strings.Contains(failed[0].Error, "reports") {
		t.Errorf("Failed().All returned %+v, %v, want 1 failure naming reports", failed, err)
	}
}

type typedSliceJob struct {
	Item int
}

func (typedSliceJob) Handle(context.Context) error { return nil }

func TestQueueTypedSlices(t *testing.T) {
	client := laraveltest.New(t, laravel.Options{
		Drivers:    []db.Driver{sqlite.Driver},
		Jobs:       []any{typedSliceJob{}},
		Migrations: []db.Migration{{Name: "2026_11_27_000001_queue", Run: queue.CreateTables}},
	}, laraveltest.Env(map[string]string{"DATABASE_URL": "sqlite::memory:"}), laraveltest.RefreshDatabase)

	fake := queuetest.New(client)
	items := []typedSliceJob{{Item: 1}, {Item: 2}, {Item: 3}}

	if ids, err := queue.Bulk(client.Context(), items); err != nil || len(ids) != 3 {
		t.Fatalf("queue.Bulk(items) = (%d ids, %v), want 3 ids", len(ids), err)
	}
	fake.AssertPushedTimes[typedSliceJob](3)

	if _, err := queue.NewBatch(items).Name("TypedSlice").Dispatch(client.Context()); err != nil {
		t.Fatalf("queue.NewBatch(items): %v", err)
	}
	fake.AssertBatched(func(b queue.Batched) bool {
		return b.Name == "TypedSlice" && len(b.Jobs) == 3
	})

	if _, err := queue.NewChain(items).Dispatch(client.Context()); err != nil {
		t.Fatalf("queue.NewChain(items): %v", err)
	}
}

func TestChainAndBatchChainableRoutingAndDelay(t *testing.T) {
	cfg := laraveltest.Config()
	cfg.App.Env = config.Production
	cfg.Database.URL = "sqlite::memory:"
	cfg.Queue.Default = "sync"
	cfg.Queue.Connections["reports"] = cfg.Queue.Connections["sync"]

	client := laraveltest.New(t, laravel.Options{
		Config:     cfg,
		Drivers:    []db.Driver{sqlite.Driver},
		Jobs:       []any{typedSliceJob{}},
		Migrations: []db.Migration{{Name: "2026_11_27_000001_queue", Run: queue.CreateTables}},
	}, laraveltest.RefreshDatabase)

	fake := queuetest.New(client)
	items := []typedSliceJob{{Item: 1}, {Item: 2}}

	if _, err := queue.NewChain(items).
		OnConnection("reports").
		OnQueue("podcasts").
		Delay(5 * time.Minute).
		Dispatch(client.Context()); err != nil {
		t.Fatalf("chain dispatch: %v", err)
	}
	fake.AssertPushed(func(p queuetest.Job[typedSliceJob]) bool {
		return p.Job.Item == 1 && p.Connection == "reports" && p.Queue == "podcasts" && p.Delay == 5*time.Minute
	})

	until := client.Now().Add(2 * time.Hour)
	if _, err := queue.NewBatch(items).
		Name("Reports").
		OnConnection("reports").
		OnQueue("imports").
		DelayUntil(until).
		Dispatch(client.Context()); err != nil {
		t.Fatalf("batch dispatch: %v", err)
	}
	fake.AssertBatched(func(b queue.Batched) bool {
		return b.Name == "Reports" && b.Connection == "reports" && b.Queue == "imports"
	})
}
