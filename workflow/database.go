package workflow

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"go.laravel.com/db"
	"go.laravel.com/internal/scope"
)

const (
	// chunk is how many runs one prune statement deletes, within every
	// database's limit on placeholders.
	chunk = 200
	// numberTries is how many times a resume, a unique start, or a token
	// claim tries again while others take the number, the key, or the token
	// it read.
	numberTries = 10
)

// DatabaseStore implements [Store] using five database tables: workflow_runs,
// workflow_steps, workflow_waits, workflow_resumes, and workflow_attributes.
// Each statement commits independently so concurrent [DatabaseStore.Wait] and
// [DatabaseStore.Resume] calls observe each other's writes.
//
// workflow_runs.lease_token holds the active [Lease] token while a worker
// holds a run, so stalled advances whose lease expired cannot write to the
// run, its steps, its waits, or its attributes.
//
// A row of workflow_waits means the run owns the token, and the primary key
// on the token keeps two runs from owning it. Its number is the value the run
// waits for now, or NULL when it doesn't wait. workflow_resumes numbers the
// values each run keeps for each token, and its primary key on the run,
// token, and number keeps two resumes from taking one number. A run gives up
// its tokens in the statement after the one that finishes it. If the process
// stops in between, the next run that claims one of those tokens finds its
// owner finished and takes the token over.
type DatabaseStore struct {
	conn *db.DB
	// leases is the pool that Renew runs on, so steps can't keep it from
	// their run's lease by holding all of conn's connections.
	leases *db.DB
	prefix string
}

// NewDatabaseStore constructs a [DatabaseStore] backed by conn. It renews
// leases on conn's [db.DB.Apart] pool.
func NewDatabaseStore(conn *db.DB) *DatabaseStore {
	return &DatabaseStore{conn: conn, leases: conn.Apart()}
}

// WithPrefix returns a copy of s whose table names are prefixed with prefix,
// such as "app_" for "app_workflow_runs".
func (s *DatabaseStore) WithPrefix(prefix string) *DatabaseStore {
	return &DatabaseStore{conn: s.conn, leases: s.leases, prefix: prefix}
}

const (
	runsTable       = "workflow_runs"
	stepsTable      = "workflow_steps"
	waitsTable      = "workflow_waits"
	resumesTable    = "workflow_resumes"
	attributesTable = "workflow_attributes"
)

func (s *DatabaseStore) table(name string) *db.Query {
	return db.Table(s.prefix + name).On(s.conn.Writer())
}

func (s *DatabaseStore) run(id RunID) *db.Query {
	return s.table(runsTable).Where("id", "=", string(id))
}

func (s *DatabaseStore) holding(id RunID, lease Lease) *db.Query {
	return s.run(id).Where("status", "=", string(Running)).Where("lease_token", "=", string(lease))
}

func (s *DatabaseStore) checkLease(ctx context.Context, id RunID, lease Lease) error {
	held, err := s.holding(id, lease).Exists(ctx)
	if err != nil {
		return err
	}
	if !held {
		return ErrLeaseLost
	}

	return nil
}

// kept is the values that run keeps for token.
func (s *DatabaseStore) kept(run RunID, token string) *db.Query {
	return s.table(resumesTable).Where("run_id", "=", string(run)).Where("token", "=", token)
}

func (s *DatabaseStore) waitRow(token string, run RunID) *db.Query {
	return s.table(waitsTable).Where("token", "=", token).Where("run_id", "=", string(run))
}

var unfinished = []string{string(Pending), string(Waiting), string(Running)}

type runRow struct {
	ID         string     `db:"id"`
	Workflow   string     `db:"workflow"`
	Input      string     `db:"input"`
	Context    string     `db:"context"`
	Connection string     `db:"connection"`
	Queue      string     `db:"queue"`
	Status     string     `db:"status"`
	Output     *string    `db:"output"`
	Error      *string    `db:"error"`
	WakeAt     *time.Time `db:"wake_at"`
	CreatedAt  time.Time  `db:"created_at"`
	FinishedAt *time.Time `db:"finished_at"`
	PurgeData  bool       `db:"purge_data"`
}

var runColumns = []string{"id", "workflow", "input", "context", "connection", "queue", "status", "output", "error", "wake_at", "created_at", "finished_at", "purge_data"}

type entryRow struct {
	Kind       string     `db:"kind"`
	Name       string     `db:"name"`
	Status     string     `db:"status"`
	Tries      int        `db:"tries"`
	Output     *string    `db:"output"`
	Error      *string    `db:"error"`
	WakeAt     *time.Time `db:"wake_at"`
	StartedAt  time.Time  `db:"started_at"`
	FinishedAt *time.Time `db:"finished_at"`
}

type attributeRow struct {
	RunID string `db:"run_id"`
	Name  string `db:"name"`
	Value string `db:"value"`
}

// timeOrNull returns t, or nil for the zero time.
func timeOrNull(t time.Time) any {
	if t.IsZero() {
		return nil
	}

	return t
}

// nullable returns s, or nil when it's empty.
func nullable(s string) any {
	if s == "" {
		return nil
	}

	return s
}

// deref returns *p, or the zero value when p is nil.
func deref[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}

	return *p
}

func (row runRow) record() (RunRecord, error) {
	status, err := ParseStatus(row.Status)
	if err != nil {
		return RunRecord{}, fmt.Errorf("workflow: the run %s has an invalid status: %w", row.ID, err)
	}

	return RunRecord{
		ID:         RunID(row.ID),
		Workflow:   row.Workflow,
		Input:      row.Input,
		Context:    row.Context,
		Connection: row.Connection,
		Queue:      row.Queue,
		Status:     status,
		Output:     deref(row.Output),
		Error:      deref(row.Error),
		WakeAt:     deref(row.WakeAt),
		CreatedAt:  row.CreatedAt,
		FinishedAt: deref(row.FinishedAt),
		Attributes: map[string]string{},
		Purge:      row.PurgeData,
	}, nil
}

func (s *DatabaseStore) selectRuns(ctx context.Context, q *db.Query) ([]RunRecord, error) {
	rows, err := q.Select(runColumns...).Get[runRow](ctx)
	if err != nil {
		return nil, err
	}
	runs := make([]RunRecord, len(rows))
	byID := make(map[RunID]int, len(rows))
	ids := make([]string, len(rows))
	for i, row := range rows {
		run, err := row.record()
		if err != nil {
			return nil, err
		}
		runs[i], byID[run.ID], ids[i] = run, i, row.ID
	}

	for chunked := range slices.Chunk(ids, chunk) {
		attributes, err := s.table(attributesTable).WhereIn("run_id", chunked).Select("run_id", "name", "value").Get[attributeRow](ctx)
		if err != nil {
			return nil, err
		}
		for _, a := range attributes {
			runs[byID[RunID(a.RunID)]].Attributes[a.Name] = a.Value
		}
	}

	return runs, nil
}

func (s *DatabaseStore) writeAttributes(ctx context.Context, id RunID, attributes map[string]string) error {
	if len(attributes) == 0 {
		return nil
	}
	rows := make([]db.Values, 0, len(attributes))
	for _, name := range slices.Sorted(maps.Keys(attributes)) {
		rows = append(rows, db.Values{"run_id": string(id), "name": name, "value": attributes[name]})
	}

	return s.table(attributesTable).Insert(ctx, rows...)
}

// releaseTokens gives up the runs' tokens.
func (s *DatabaseStore) releaseTokens(ctx context.Context, ids []string) error {
	_, err := s.table(waitsTable).WhereIn("run_id", ids).Delete(ctx)

	return err
}

// forgetValues deletes the values the runs keep.
func (s *DatabaseStore) forgetValues(ctx context.Context, ids []string) error {
	_, err := s.table(resumesTable).WhereIn("run_id", ids).Delete(ctx)

	return err
}

// owner returns the unfinished run that owns token, taking the token from an
// owner that finished without giving it up.
func (s *DatabaseStore) owner(ctx context.Context, token string) (RunID, bool, error) {
	owners, err := s.table(waitsTable).Where("token", "=", token).Pluck[string](ctx, "run_id")
	if err != nil || len(owners) == 0 {
		return "", false, err
	}
	owner := RunID(owners[0])
	active, err := s.run(owner).WhereIn("status", unfinished).Exists(ctx)
	if err != nil || active {
		return owner, active, err
	}
	_, err = s.waitRow(token, owner).Delete(ctx)

	return "", false, err
}

// take makes run own token, waiting for number, unless another unfinished
// run owns it.
func (s *DatabaseStore) take(ctx context.Context, token string, run RunID, number int) error {
	n := any(number)
	if number <= 0 {
		n = nil
	}
	for range numberTries {
		inserted, err := s.table(waitsTable).InsertOrIgnore(ctx, db.Values{"token": token, "run_id": string(run), "number": n, "resumed_at": nil})
		if err != nil || inserted == 1 {
			return err
		}
		owner, found, err := s.owner(ctx, token)
		switch {
		case err != nil:
			return err
		case found && owner == run:
			_, err := s.waitRow(token, run).Update(ctx, db.Values{"number": n, "resumed_at": nil})
			return err
		case found:
			return &TokenOwnedError{Token: token, Owner: owner}
		}
		// The owner finished, so try to take the token again.
	}

	return fmt.Errorf("workflow: the token `%s` changed hands too often to claim", token)
}

// finish saves a finished run's fields, as record holds them, to the run
// that guarded selects, and gives up the run's unique key and lease. It
// reports false when guarded selects no run.
func (s *DatabaseStore) finish(ctx context.Context, record RunRecord, guarded *db.Query) (bool, error) {
	values := db.Values{
		"status":       string(record.Status),
		"output":       nullable(record.Output),
		"error":        nullable(record.Error),
		"wake_at":      nil,
		"finished_at":  timeOrNull(record.FinishedAt),
		"leased_until": nil,
		"lease_token":  nil,
		"unique_key":   nil,
	}
	if record.Purge {
		values["input"] = record.Input
		values["context"] = record.Context
	}
	finished, err := guarded.Update(ctx, values)
	if err != nil || finished == 0 {
		return false, err
	}

	id := string(record.ID)
	if record.Purge {
		if _, err := s.table(stepsTable).Where("run_id", "=", id).Update(ctx, db.Values{"output": nil, "error": nil}); err != nil {
			return false, err
		}
	}
	ids := []string{id}
	if err := s.releaseTokens(ctx, ids); err != nil {
		return false, err
	}
	if record.Status != Failed || record.Purge {
		if err := s.forgetValues(ctx, ids); err != nil {
			return false, err
		}
	}

	return true, nil
}

// Create implements [Store.Create].
func (s *DatabaseStore) Create(ctx context.Context, run NewRun) (RunID, error) {
	record := NewRecord(run)
	row := db.Values{
		"id":         string(record.ID),
		"workflow":   record.Workflow,
		"input":      record.Input,
		"context":    record.Context,
		"connection": record.Connection,
		"queue":      record.Queue,
		"status":     string(record.Status),
		"wake_at":    timeOrNull(record.WakeAt),
		"created_at": record.CreatedAt,
		"unique_key": nullable(run.Unique),
		"purge_data": record.Purge,
	}
	if run.Unique == "" {
		if err := s.table(runsTable).Insert(ctx, row); err != nil {
			return "", err
		}
		return "", s.created(ctx, run)
	}

	for range numberTries {
		created, err := s.table(runsTable).InsertOrIgnore(ctx, row)
		if err != nil {
			return "", err
		}
		if created == 1 {
			return "", s.created(ctx, run)
		}
		// The run holding the key may finish before it's read, so try again
		// then.
		holders, err := s.table(runsTable).Where("unique_key", "=", run.Unique).Pluck[string](ctx, "id")
		if err != nil {
			return "", err
		}
		if len(holders) > 0 {
			return RunID(holders[0]), nil
		}
	}

	return "", fmt.Errorf("workflow: the run with the unique key `%s` couldn't be saved", run.Unique)
}

// created claims the tokens of a run Create saved and writes its
// attributes. When another unfinished run owns one of the tokens, it deletes
// the run again.
func (s *DatabaseStore) created(ctx context.Context, run NewRun) error {
	for _, token := range run.Tokens {
		taken := s.take(ctx, token, run.ID, 0)
		if taken == nil {
			continue
		}
		if err := s.releaseTokens(ctx, []string{string(run.ID)}); err != nil {
			return err
		}
		if _, err := s.run(run.ID).Delete(ctx); err != nil {
			return err
		}

		return taken
	}

	return s.writeAttributes(ctx, run.ID, run.Attributes)
}

// Claim implements [Store.Claim].
func (s *DatabaseStore) Claim(ctx context.Context, id RunID, lease time.Duration) (Claim, error) {
	now := time.Now()
	token := NewLease()
	claimed, err := s.run(id).
		WhereIn("status", unfinished).
		WhereGroup(func(q *db.Query) *db.Query {
			return q.WhereNull("leased_until").OrWhere("leased_until", "<=", now)
		}).
		Update(ctx, db.Values{
			"status":       string(Running),
			"leased_until": now.Add(lease),
			"lease_token":  string(token),
		})
	if err != nil {
		return Claim{}, err
	}
	if claimed == 0 {
		statuses, err := s.run(id).Pluck[string](ctx, "status")
		if err != nil {
			return Claim{}, err
		}
		if len(statuses) == 0 || Status(statuses[0]).Ended() {
			return Claim{State: Ended}, nil
		}
		return Claim{State: Held}, nil
	}

	run, found, err := s.Find(ctx, id)
	if err != nil || !found {
		return Claim{State: Ended}, err
	}
	entries, err := s.Entries(ctx, id)
	if err != nil {
		return Claim{}, err
	}

	return Claim{State: Claimed, Run: run, Entries: entries, Lease: token}, nil
}

// Record implements [Store.Record].
func (s *DatabaseStore) Record(ctx context.Context, id RunID, lease Lease, entry Entry) error {
	if err := s.checkLease(ctx, id, lease); err != nil {
		return err
	}
	_, err := s.table(stepsTable).Upsert(ctx, []db.Values{{
		"run_id":      string(id),
		"kind":        string(entry.Kind),
		"name":        entry.Name,
		"status":      string(entry.Status),
		"tries":       entry.Tries,
		"output":      nullable(entry.Output),
		"error":       nullable(entry.Error),
		"wake_at":     timeOrNull(entry.WakeAt),
		"started_at":  entry.StartedAt,
		"finished_at": timeOrNull(entry.FinishedAt),
	}}, []string{"run_id", "kind", "name"}, []string{"status", "tries", "output", "error", "wake_at", "finished_at"})

	return err
}

// Wait implements [Store.Wait].
func (s *DatabaseStore) Wait(ctx context.Context, id RunID, lease Lease, token string, number int) (string, bool, error) {
	if err := s.checkLease(ctx, id, lease); err != nil {
		return "", false, err
	}
	if err := s.take(ctx, token, id, number); err != nil {
		return "", false, err
	}

	values, err := s.kept(id, token).Where("number", "=", number).Pluck[string](ctx, "value")
	if err != nil {
		return "", false, err
	}
	if len(values) == 0 {
		return "", false, nil
	}
	if err := s.StopWaiting(ctx, id, lease, token); err != nil {
		return "", false, err
	}

	return values[0], true, nil
}

// StopWaiting implements [Store.StopWaiting].
func (s *DatabaseStore) StopWaiting(ctx context.Context, id RunID, lease Lease, token string) error {
	if err := s.checkLease(ctx, id, lease); err != nil {
		return err
	}
	_, err := s.waitRow(token, id).Update(ctx, db.Values{"number": nil, "resumed_at": nil})

	return err
}

// Resume implements [Store.Resume].
func (s *DatabaseStore) Resume(ctx context.Context, token, value string) (RunID, bool, error) {
	owner, found, err := s.owner(ctx, token)
	if err != nil || !found {
		return "", false, err
	}
	number, err := s.keep(ctx, owner, token, value)
	if err != nil {
		return "", false, err
	}
	answered := func() *db.Query {
		return s.waitRow(token, owner).WhereNotNull("number").Where("number", "<=", number)
	}
	if _, err := answered().Update(ctx, db.Values{"resumed_at": scope.Now(ctx)}); err != nil {
		return "", false, err
	}
	due, err := answered().Exists(ctx)

	return owner, due, err
}

// keep adds value to the end of the values that owner keeps for token, and
// returns its number.
func (s *DatabaseStore) keep(ctx context.Context, owner RunID, token, value string) (int64, error) {
	for range numberTries {
		last, err := s.kept(owner, token).Max[*int64](ctx, "number")
		if err != nil {
			return 0, err
		}
		next := deref(last) + 1
		inserted, err := s.table(resumesTable).InsertOrIgnore(ctx, db.Values{"run_id": string(owner), "token": token, "number": next, "value": value, "created_at": scope.Now(ctx)})
		if err != nil || inserted == 1 {
			return next, err
		}
	}

	return 0, fmt.Errorf("workflow: the token `%s` got too many resumes at once to number its value", token)
}

// Waiting implements [Store.Waiting].
func (s *DatabaseStore) Waiting(ctx context.Context, token string) (RunID, bool, error) {
	runs, err := s.table(waitsTable).Where("token", "=", token).WhereNotNull("number").Pluck[string](ctx, "run_id")
	if err != nil || len(runs) == 0 {
		return "", false, err
	}

	return RunID(runs[0]), true, nil
}

// SetAttributes implements [Store.SetAttributes].
func (s *DatabaseStore) SetAttributes(ctx context.Context, id RunID, lease Lease, attributes map[string]string) error {
	if err := s.checkLease(ctx, id, lease); err != nil {
		return err
	}
	if _, err := s.table(attributesTable).Where("run_id", "=", string(id)).Delete(ctx); err != nil {
		return err
	}

	return s.writeAttributes(ctx, id, attributes)
}

// Renew implements [Store.Renew].
func (s *DatabaseStore) Renew(ctx context.Context, id RunID, lease Lease, duration time.Duration) error {
	renewed, err := s.holding(id, lease).On(s.leases).Update(ctx, db.Values{"leased_until": time.Now().Add(duration)})
	if err != nil {
		return err
	}
	if renewed == 0 {
		return ErrLeaseLost
	}

	return nil
}

// Release implements [Store.Release].
func (s *DatabaseStore) Release(ctx context.Context, id RunID, lease Lease, outcome Outcome, now time.Time) error {
	if outcome.Status != Completed && outcome.Status != Failed {
		released, err := s.holding(id, lease).Update(ctx, db.Values{
			"status":       string(Waiting),
			"wake_at":      timeOrNull(outcome.WakeAt),
			"leased_until": nil,
			"lease_token":  nil,
		})
		if err != nil {
			return err
		}
		if released == 0 {
			return ErrLeaseLost
		}

		return nil
	}

	record, found, err := s.Find(ctx, id)
	if err != nil {
		return err
	}
	if !found {
		return ErrLeaseLost
	}
	record.End(outcome, now)

	finished, err := s.finish(ctx, record, s.holding(id, lease))
	if err != nil {
		return err
	}
	if !finished {
		return ErrLeaseLost
	}

	return nil
}

// Find implements [Store.Find].
func (s *DatabaseStore) Find(ctx context.Context, id RunID) (RunRecord, bool, error) {
	runs, err := s.selectRuns(ctx, s.run(id))
	if err != nil || len(runs) == 0 {
		return RunRecord{}, false, err
	}

	return runs[0], true, nil
}

// Entries implements [Store.Entries].
func (s *DatabaseStore) Entries(ctx context.Context, id RunID) ([]Entry, error) {
	rows, err := s.table(stepsTable).Where("run_id", "=", string(id)).
		Select("kind", "name", "status", "tries", "output", "error", "wake_at", "started_at", "finished_at").
		OrderBy("id").Get[entryRow](ctx)
	if err != nil {
		return nil, err
	}
	entries := make([]Entry, len(rows))
	for i, row := range rows {
		entries[i] = Entry{
			Kind:       Kind(row.Kind),
			Name:       row.Name,
			Status:     Status(row.Status),
			Tries:      row.Tries,
			Output:     deref(row.Output),
			Error:      deref(row.Error),
			WakeAt:     deref(row.WakeAt),
			StartedAt:  row.StartedAt,
			FinishedAt: deref(row.FinishedAt),
		}
	}

	return entries, nil
}

// List implements [Store.List].
func (s *DatabaseStore) List(ctx context.Context, filter Filter) ([]RunRecord, error) {
	q := s.table(runsTable)
	if filter.Status != "" {
		q = q.Where("status", "=", string(filter.Status))
	}
	if filter.Workflow != "" {
		q = q.Where("workflow", "=", filter.Workflow)
	}
	for _, name := range slices.Sorted(maps.Keys(filter.Attributes)) {
		labelled := db.Table(s.prefix+attributesTable).Where("name", "=", name).Where("value", "=", filter.Attributes[name]).Select("run_id")
		q = q.WhereIn("id", labelled)
	}
	q = q.OrderByDesc("id")
	if filter.Limit > 0 {
		q = q.Limit(filter.Limit)
	}

	return s.selectRuns(ctx, q)
}

// Cancel implements [Store.Cancel].
func (s *DatabaseStore) Cancel(ctx context.Context, id RunID, reason string, now time.Time) (bool, error) {
	record, found, err := s.Find(ctx, id)
	if err != nil || !found || record.Status.Ended() {
		return false, err
	}
	record.Cancel(reason, now)

	return s.finish(ctx, record, s.run(id).WhereIn("status", unfinished))
}

// Retry implements [Store.Retry].
func (s *DatabaseStore) Retry(ctx context.Context, id RunID, now time.Time) (bool, error) {
	retried, err := s.run(id).Where("status", "=", string(Failed)).Where("purge_data", "=", false).Update(ctx, db.Values{
		"status": string(Pending), "error": nil, "wake_at": now, "finished_at": nil,
	})
	if err != nil || retried == 0 {
		return false, err
	}
	_, err = s.table(stepsTable).Where("run_id", "=", string(id)).Where("status", "=", string(Failed)).Delete(ctx)

	return err == nil, err
}

// Overdue implements [Store.Overdue].
func (s *DatabaseStore) Overdue(ctx context.Context, now time.Time) ([]RunRecord, error) {
	resumed := db.Table(s.prefix + waitsTable).WhereNotNull("number").WhereNotNull("resumed_at").Select("run_id")
	system := time.Now()
	q := s.table(runsTable).WhereGroup(func(q *db.Query) *db.Query {
		return q.WhereGroup(func(q *db.Query) *db.Query {
			return q.WhereIn("status", []string{string(Pending), string(Waiting)}).Where("wake_at", "<=", now)
		}).OrWhereGroup(func(q *db.Query) *db.Query {
			return q.Where("status", "=", string(Running)).WhereGroup(func(q *db.Query) *db.Query {
				return q.WhereNull("leased_until").OrWhere("leased_until", "<=", system)
			})
		}).OrWhereGroup(func(q *db.Query) *db.Query {
			return q.Where("status", "=", string(Waiting)).WhereIn("id", resumed)
		})
	})

	return s.selectRuns(ctx, q.OrderBy("id"))
}

// Prune implements [Store.Prune].
func (s *DatabaseStore) Prune(ctx context.Context, before time.Time) (int64, error) {
	var deleted int64
	for {
		ids, err := s.table(runsTable).Where("finished_at", "<", before).OrderBy("finished_at").Limit(chunk).Pluck[string](ctx, "id")
		if err != nil || len(ids) == 0 {
			return deleted, err
		}
		if _, err := s.table(stepsTable).WhereIn("run_id", ids).Delete(ctx); err != nil {
			return deleted, err
		}
		if _, err := s.table(attributesTable).WhereIn("run_id", ids).Delete(ctx); err != nil {
			return deleted, err
		}
		if err := s.releaseTokens(ctx, ids); err != nil {
			return deleted, err
		}
		if err := s.forgetValues(ctx, ids); err != nil {
			return deleted, err
		}
		n, err := s.table(runsTable).WhereIn("id", ids).Delete(ctx)
		deleted += n
		if err != nil {
			return deleted, err
		}
	}
}
