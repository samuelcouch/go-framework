package laravel_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/eventtest"
	"go.laravel.com/laraveltest"
	"go.laravel.com/log"
	"go.laravel.com/routing"
	"go.laravel.com/web"
	"go.laravel.com/workflow"
	"go.laravel.com/workflowtest"
)

// receipt is what checkoutFlow's charge step returns.
type receipt struct {
	ID     string `json:"id"`
	Amount int    `json:"amount"`
}

// checkoutFlow charges, sleeps a day, and ships, noting every step it runs
// under Key. Its charge fails FailCharge times first.
type checkoutFlow struct {
	Key        string `json:"key"`
	FailCharge int    `json:"fail_charge"`
	Fatal      bool   `json:"fatal"`
}

func (c checkoutFlow) Handle(run *workflow.Run) (string, error) {
	note(c.Key, "handle")
	charged, err := run.Step("charge", func(ctx context.Context) (receipt, error) {
		if n := note(c.Key, "charge"); n <= c.FailCharge {
			if c.Fatal {
				return receipt{}, workflow.Fatal(errors.New("the card was declined"))
			}

			return receipt{}, fmt.Errorf("the gateway timed out on try %d", n)
		}

		return receipt{ID: "re_1", Amount: 4200}, nil
	}, workflow.Tries(3), workflow.Backoff(time.Minute, 5*time.Minute))
	if err != nil {
		if errors.As(err, new(*workflow.StepFailedError)) {
			if err := run.Do("release stock", func(context.Context) error {
				note(c.Key, "release")
				return nil
			}); err != nil {
				return "", err
			}
		}

		return "", err
	}
	if err := run.Sleep(24 * time.Hour); err != nil {
		return "", err
	}
	if err := run.Do("ship", func(context.Context) error {
		note(c.Key, "ship")
		return nil
	}); err != nil {
		return "", err
	}

	return charged.ID, nil
}

var noteKeys atomic.Int64

// noteKey returns a key for note that no other test shares, nor another
// run of the same test under go test -count.
func noteKey(t *testing.T) string {
	return fmt.Sprintf("%s#%d", t.Name(), noteKeys.Add(1))
}

func workflowClient(t *testing.T, workflows ...any) *laraveltest.Client {
	t.Helper()

	return laraveltest.New(t, laravel.Options{
		Workflows: workflows,
	})
}

func TestAWorkflowReplaysItsJournalAndRunsEachStepOnce(t *testing.T) {
	client := workflowClient(t, checkoutFlow{})
	key := noteKey(t)

	run := workflowtest.Start(client, checkoutFlow{Key: key})
	run.AssertSleeping().AssertStepRan("charge").AssertStepNotRan("ship")

	run.Advance().AssertSleeping()
	client.Travel(24*time.Hour + time.Second)
	run.Advance().AssertCompletedWith("re_1").AssertStepRan("ship").AssertStepTries("charge", 1)

	got := strings.Join(noted(key), ",")
	if want := "handle,charge,handle,handle,ship"; got != want {
		t.Errorf("the run did %s, want %s", got, want)
	}
}

func TestAFailedStepWaitsForItsBackoffBeforeItsNextTry(t *testing.T) {
	client := workflowClient(t, checkoutFlow{})
	key := noteKey(t)

	run := workflowtest.Start(client, checkoutFlow{Key: key, FailCharge: 2})
	run.AssertRetrying("charge")

	run.Advance().AssertRetrying("charge").AssertStepTries("charge", 1)
	client.Travel(time.Minute + time.Second)
	run.Advance().AssertRetrying("charge").AssertStepTries("charge", 2)
	client.Travel(time.Minute + time.Second)
	run.Advance().AssertRetrying("charge").AssertStepTries("charge", 2)
	client.Travel(4 * time.Minute)
	run.Advance().AssertSleeping().AssertStepTries("charge", 3)
}

func TestAStepThatRunsOutOfTriesFailsSoTheWorkflowCanCompensate(t *testing.T) {
	client := workflowClient(t, checkoutFlow{})
	key := noteKey(t)

	run := workflowtest.Start(client, checkoutFlow{Key: key, FailCharge: 1, Fatal: true})
	run.AssertFailedWith("the card was declined").AssertStepRan("release stock").AssertStepTries("charge", 1)

	step, _ := run.Info().Step(workflow.KindStep, "charge")
	if step.Status != workflow.Failed || step.Error != "the card was declined" {
		t.Errorf("the charge step is %s with %q", step.Status, step.Error)
	}
}

func TestWithStepReplacesAStepsOutput(t *testing.T) {
	client := workflowClient(t, checkoutFlow{})
	key := noteKey(t)

	run := workflowtest.Start(client, checkoutFlow{Key: key}, workflowtest.WithStep("charge", receipt{ID: "re_test"}))
	client.Travel(25 * time.Hour)
	run.Advance().AssertCompletedWith("re_test").AssertStepTries("charge", 0)

	if got := noted(key); len(got) == 0 || strings.Contains(strings.Join(got, ","), "charge") {
		t.Errorf("the charge step ran: %v", got)
	}
}

// decision is what an approver decides on an expense.
type decision string

func decisionToken(expense int) workflow.Token[decision] {
	return workflow.Token[decision](fmt.Sprintf("expenses.%d.decision", expense))
}

// approvalFlow waits up to three days for a decision on its expense, then
// notes it.
type approvalFlow struct {
	Key     string `json:"key"`
	Expense int    `json:"expense"`
}

func (a approvalFlow) Handle(run *workflow.Run) (decision, error) {
	run.SetAttribute("expense", fmt.Sprint(a.Expense))
	if err := run.Do("notify approver", func(context.Context) error {
		note(a.Key, "notify")
		return nil
	}); err != nil {
		return "", err
	}
	d, decided, err := run.WaitWithin(decisionToken(a.Expense), 72*time.Hour)
	if err != nil {
		return "", err
	}
	if !decided {
		return "expired", nil
	}

	return d, nil
}

func TestAResumedWaitReturnsItsValue(t *testing.T) {
	client := workflowClient(t, approvalFlow{})
	ctx := client.Context()

	id, err := workflow.Start(ctx, approvalFlow{Key: noteKey(t), Expense: 7})
	if err != nil {
		t.Fatal(err)
	}
	info, _, _ := workflow.Find(ctx, id)
	if info.Status != workflow.Waiting || info.Attributes["expense"] != "7" {
		t.Fatalf("the run is %s with %v, want waiting with its expense", info.Status, info.Attributes)
	}
	waiting, found, err := workflow.WaitingFor(ctx, decisionToken(7))
	if err != nil || !found || waiting.ID != id {
		t.Fatalf("WaitingFor returned %v, %v, %v", waiting, found, err)
	}

	resumed, err := workflow.Resume(ctx, decisionToken(7), "approved")
	if err != nil || resumed != workflow.ResumeDelivered {
		t.Fatalf("Resume returned %v, %v", resumed, err)
	}
	info, _, _ = workflow.Find(ctx, id)
	if info.Status != workflow.Completed || string(info.Output) != `"approved"` {
		t.Fatalf("the run is %s with %s, want completed with approved", info.Status, info.Output)
	}

	again, err := workflow.Resume(ctx, decisionToken(7), "rejected")
	if err != nil || again != workflow.ResumeNotFound {
		t.Errorf("a second Resume returned %v, %v, want ResumeNotFound", again, err)
	}
	if _, found, _ := workflow.WaitingFor(ctx, decisionToken(7)); found {
		t.Errorf("a run waits for the token of a finished run")
	}
	workflowtest.Start(client, approvalFlow{Key: noteKey(t), Expense: 7}).AssertWaitingFor(decisionToken(7))
}

func TestOneUnfinishedRunOwnsAToken(t *testing.T) {
	client := workflowClient(t, approvalFlow{})
	ctx := client.Context()

	owner := workflowtest.Start(client, approvalFlow{Key: noteKey(t), Expense: 10}).AssertWaitingFor(decisionToken(10))
	workflowtest.Start(client, approvalFlow{Key: noteKey(t), Expense: 10}).
		AssertFailedWith("waits for the token `expenses.10.decision`, which the unfinished run " + string(owner.ID()) + " owns")
	_, err := workflow.ClaimToken(decisionToken(10)).Start(ctx, approvalFlow{Key: noteKey(t), Expense: 10})
	if owned := (*workflow.TokenOwnedError)(nil); !errors.As(err, &owned) || owned.Owner != owner.ID() {
		t.Errorf("a start that claims an owned token returned %v, want a TokenOwnedError naming %s", err, owner.ID())
	}
	owner.Resume(decisionToken(10), "approved").AssertCompletedWith("approved")
}

func TestAWaitTimesOutAfterItsTimeout(t *testing.T) {
	client := workflowClient(t, approvalFlow{})

	run := workflowtest.Start(client, approvalFlow{Key: noteKey(t), Expense: 8})
	run.AssertWaitingFor(decisionToken(8))
	client.Travel(71 * time.Hour)
	run.Advance().AssertWaitingFor(decisionToken(8))
	client.Travel(2 * time.Hour)
	run.Advance().AssertCompletedWith("expired")

	step, _ := run.Info().Step(workflow.KindWait, string(decisionToken(8)))
	if !step.TimedOut {
		t.Errorf("the wait didn't record its timeout: %+v", step)
	}
}

func TestAResumeBeforeTheWaitIsKeptOnlyForARunThatClaimedTheToken(t *testing.T) {
	client := workflowClient(t, approvalFlow{})
	ctx := client.Context()

	lost, err := workflow.Resume(ctx, decisionToken(9), "approved")
	if err != nil || lost != workflow.ResumeNotFound {
		t.Fatalf("Resume returned %v, %v, want ResumeNotFound", lost, err)
	}
	id, err := workflow.ClaimToken(decisionToken(9)).Delay(time.Hour).Start(ctx, approvalFlow{Key: noteKey(t), Expense: 9})
	if err != nil {
		t.Fatal(err)
	}
	kept, err := workflow.Resume(ctx, decisionToken(9), "rejected")
	if err != nil || kept != workflow.ResumeDelivered {
		t.Fatalf("Resume returned %v, %v, want ResumeDelivered", kept, err)
	}
	client.Travel(time.Hour + time.Second)
	client.Command("workflow:recover").AssertSuccessful()
	if info, _, _ := workflow.Find(ctx, id); info.Status != workflow.Completed || string(info.Output) != `"rejected"` {
		t.Errorf("the run is %s with %s, want completed with rejected", info.Status, info.Output)
	}
}

// ballotFlow counts votes from its inbox until three arrive or a day
// passes without one.
type ballotFlow struct {
	Expense int `json:"expense"`
}

func votes(expense int) workflow.Token[int] {
	return workflow.Token[int](fmt.Sprintf("expenses.%d.votes", expense))
}

func (b ballotFlow) Handle(run *workflow.Run) (int, error) {
	inbox := run.Inbox(votes(b.Expense))
	total := 0
	for range 3 {
		vote, ok, err := inbox.NextWithin(24 * time.Hour)
		if err != nil || !ok {
			return total, err
		}
		total += vote
	}

	return total, nil
}

func TestAnInboxReadsEveryValueInOrder(t *testing.T) {
	client := workflowClient(t, ballotFlow{})
	ctx := client.Context()

	run := workflowtest.Start(client, ballotFlow{Expense: 1}, workflowtest.ClaimToken(votes(1)))
	run.AssertWaitingFor(votes(1))
	if _, err := workflow.Resume(ctx, votes(1), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.Resume(ctx, votes(1), 10); err != nil {
		t.Fatal(err)
	}
	run.Advance().AssertWaitingFor(votes(1))
	run.Resume(votes(1), 100).AssertCompletedWith(111)

	timedOut := workflowtest.Start(client, ballotFlow{Expense: 2})
	timedOut.Resume(votes(2), 5)
	client.Travel(25 * time.Hour)
	timedOut.Advance().AssertCompletedWith(5)
}

// tallyFlow waits for a decision on its expense, then for one vote.
type tallyFlow struct {
	Expense int `json:"expense"`
}

func (f tallyFlow) Handle(run *workflow.Run) (string, error) {
	d, err := run.WaitFor(decisionToken(f.Expense))
	if err != nil {
		return "", err
	}
	vote, err := run.Inbox(votes(f.Expense)).Next()
	if err != nil {
		return "", err
	}

	return fmt.Sprintf("%s by %d", d, vote), nil
}

func TestAWaitAndAnInboxReadWithoutATimeoutReturnTheirValues(t *testing.T) {
	client := workflowClient(t, tallyFlow{})
	ctx := client.Context()

	run := workflowtest.Start(client, tallyFlow{Expense: 3}).AssertWaitingFor(decisionToken(3))
	client.Travel(365 * 24 * time.Hour)
	run.Advance().AssertWaitingFor(decisionToken(3))
	run.Resume(decisionToken(3), "approved").AssertWaitingFor(votes(3))
	run.Resume(votes(3), 2).AssertCompletedWith("approved by 2")

	undecodable := workflowtest.Start(client, tallyFlow{Expense: 4})
	if _, err := workflow.Resume(ctx, workflow.Token[int](decisionToken(4)), 5); err != nil {
		t.Fatal(err)
	}
	undecodable.Advance().AssertFailedWith("the value resumed for the token `expenses.4.decision`")
}

// fanOutFlow runs two steps at the same time, and fails the second
// FailSecond times first.
type fanOutFlow struct {
	Key        string `json:"key"`
	FailSecond int    `json:"fail_second"`
}

func (f fanOutFlow) Handle(run *workflow.Run) (int, error) {
	started := make(chan struct{})
	first := run.Go("first", func(ctx context.Context) (int, error) {
		note(f.Key, "first")
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			return 0, errors.New("the second step didn't run at the same time")
		}
		return 1, nil
	})
	second := run.Go("second", func(ctx context.Context) (int, error) {
		if note(f.Key, "second") <= f.FailSecond {
			close(started)
			return 0, errors.New("not yet")
		}
		select {
		case <-started:
		default:
			close(started)
		}
		return 2, nil
	}, workflow.Backoff(time.Minute))
	a, err := first.Wait()
	if err != nil {
		return 0, err
	}
	b, err := second.Wait()
	if err != nil {
		return 0, err
	}

	return a + b, nil
}

func TestParallelStepsRunAtTheSameTimeAndKeepTheirResultsAcrossARetry(t *testing.T) {
	client := workflowClient(t, fanOutFlow{})
	key := noteKey(t)

	workflowtest.Start(client, fanOutFlow{Key: key + "ok"}).AssertCompletedWith(3)

	run := workflowtest.Start(client, fanOutFlow{Key: key, FailSecond: 1})
	run.AssertRetrying("second").AssertStepRan("first")
	client.Travel(2 * time.Minute)
	run.Advance().AssertCompletedWith(3).AssertStepTries("first", 1).AssertStepTries("second", 2)

	if got := strings.Join(noted(key), ","); got != "first,second,second" && got != "second,first,second" {
		t.Errorf("the steps ran as %s", got)
	}
}

// brokenFlow breaks a rule the runtime checks.
type brokenFlow struct {
	Rule string `json:"rule"`
}

func (b brokenFlow) Handle(run *workflow.Run) error {
	switch b.Rule {
	case "twice":
		for range 2 {
			if err := run.Do("send", func(context.Context) error { return nil }); err != nil {
				return err
			}
		}
	case "unnamed sleep":
		task := run.Go("work", func(context.Context) (int, error) { return 1, nil })
		if err := run.Sleep(time.Hour); err != nil {
			return err
		}
		_, err := task.Wait()
		return err
	}

	return nil
}

func TestAWorkflowThatBreaksAReplayRuleFails(t *testing.T) {
	client := workflowClient(t, brokenFlow{})

	workflowtest.Start(client, brokenFlow{Rule: "twice"}).AssertFailedWith("the step `send` runs twice")
	workflowtest.Start(client, brokenFlow{Rule: "unnamed sleep"}).AssertFailedWith("sleeps without a name while a task is outstanding")
}

var errAccountNotCreated = errors.New("the account couldn't be created")

// signupFlow fails when Fail is set, and notes its Failed method's error.
type signupFlow struct {
	Key  string `json:"key"`
	Fail bool   `json:"fail"`
}

func (s signupFlow) WorkflowName() string { return "signup" }

func (s signupFlow) Handle(run *workflow.Run) error {
	if s.Fail {
		return errAccountNotCreated
	}

	return run.Sleep(time.Hour, workflow.Named("grace period"))
}

func (s signupFlow) Failed(ctx context.Context, err error) error {
	note(s.Key, "failed: "+err.Error())

	return nil
}

func TestAFailedRunCallsFailedReportsAndDispatchesRunFailed(t *testing.T) {
	client := workflowClient(t, signupFlow{})
	dispatched := eventtest.New(client)
	key := noteKey(t)

	workflowtest.Start(client, signupFlow{Key: key, Fail: true}).AssertFailedWith("the account couldn't be created")

	if got := strings.Join(noted(key), ","); got != "failed: the account couldn't be created" {
		t.Errorf("Failed noted %q", got)
	}
	dispatched.AssertDispatched(func(e workflow.RunFailed) bool {
		return e.Workflow == "signup" && e.Err.Error() == "the account couldn't be created"
	})
	client.AssertReported(errAccountNotCreated)
}

func TestACompletedRunDispatchesRunCompleted(t *testing.T) {
	client := workflowClient(t, signupFlow{})
	dispatched := eventtest.New(client)

	run := workflowtest.Start(client, signupFlow{}).AssertSleeping()
	step, _ := run.Info().Step(workflow.KindSleep, "grace period")
	if step.Status != workflow.Pending {
		t.Fatalf("the named sleep is %s", step.Status)
	}
	dispatched.AssertNothingDispatched()
	client.Travel(time.Hour)
	run.Advance().AssertCompleted()
	dispatched.AssertDispatched(func(e workflow.RunCompleted) bool { return e.RunID == run.ID() && e.Workflow == "signup" })
}

func TestCancellingARunStopsItAndDispatchesRunCancelled(t *testing.T) {
	client := workflowClient(t, signupFlow{})
	dispatched := eventtest.New(client)
	ctx := client.Context()

	run := workflowtest.Start(client, signupFlow{}).AssertSleeping()
	cancelled, err := workflow.Cancel(ctx, run.ID(), "the customer left")
	if err != nil || !cancelled {
		t.Fatalf("Cancel returned %v, %v", cancelled, err)
	}
	client.Travel(2 * time.Hour)
	run.Advance().AssertCancelled()
	if run.Info().Error != "the customer left" {
		t.Errorf("the run's reason is %q", run.Info().Error)
	}
	dispatched.AssertDispatched(func(e workflow.RunCancelled) bool { return e.RunID == run.ID() && e.Reason == "the customer left" })
	dispatched.AssertNotDispatched[workflow.RunCompleted]()

	again, err := workflow.Cancel(ctx, run.ID(), "")
	if err != nil || again {
		t.Errorf("a second Cancel returned %v, %v, want false", again, err)
	}
}

func TestStartOnceStartsOneRunPerKeyUntilItEnds(t *testing.T) {
	client := workflowClient(t, signupFlow{})
	ctx := client.Context()

	first, err := workflow.StartOnce(ctx, "users.1", signupFlow{})
	if err != nil || first.Outcome != workflow.StartedNew {
		t.Fatalf("the first StartOnce returned %+v, %v", first, err)
	}
	second, err := workflow.StartOnce(ctx, "users.1", signupFlow{})
	if err != nil || second.Outcome != workflow.StartedExisting || second.ID != first.ID {
		t.Fatalf("the second StartOnce returned %+v, %v, want the first run", second, err)
	}
	encoded, err := json.Marshal(second)
	if want := `{"id":"` + string(first.ID) + `","outcome":"existing"}`; err != nil || string(encoded) != want {
		t.Errorf("the start encodes as %s, %v, want %s", encoded, err, want)
	}
	other, err := workflow.StartOnce(ctx, "users.2", signupFlow{})
	if err != nil || other.Outcome != workflow.StartedNew || other.ID == first.ID {
		t.Fatalf("another key's StartOnce returned %+v, %v", other, err)
	}

	if _, err := workflow.Cancel(ctx, first.ID, ""); err != nil {
		t.Fatal(err)
	}
	third, err := workflow.StartOnce(ctx, "users.1", signupFlow{})
	if err != nil || third.Outcome != workflow.StartedNew || third.ID == first.ID {
		t.Errorf("StartOnce after the run ended returned %+v, %v, want a new run", third, err)
	}
}

func TestStartAttributesSelectRunsAndPurgeDeletesTheirData(t *testing.T) {
	client := workflowClient(t, signupFlow{})
	ctx := client.Context()

	kept, err := workflow.Attribute("team", "7").Start(ctx, signupFlow{Key: "kept"})
	if err != nil {
		t.Fatal(err)
	}
	purged, err := workflow.Attribute("team", "8").PurgeWhenFinished().Start(ctx, signupFlow{Key: "secret", Fail: true})
	if err != nil {
		t.Fatal(err)
	}

	runs, err := workflow.From(ctx).Store().List(ctx, workflow.Filter{Attributes: map[string]string{"team": "7"}})
	if err != nil || len(runs) != 1 || runs[0].ID != kept {
		t.Fatalf("List returned %v, %v, want the team's run", runs, err)
	}
	failed, err := workflow.From(ctx).Store().List(ctx, workflow.Filter{Status: workflow.Failed, Workflow: "signup"})
	if err != nil || len(failed) != 1 || failed[0].ID != purged {
		t.Fatalf("List returned %v, %v, want the failed run", failed, err)
	}

	info, _, _ := workflow.Find(ctx, purged)
	record, _, _ := workflow.From(ctx).Store().Find(ctx, purged)
	if !info.Purged || strings.Contains(record.Input, "secret") || strings.Contains(record.Context, "secret") {
		t.Errorf("the purged run kept its input: %+v", record)
	}
	if info.Attributes["team"] != "8" {
		t.Errorf("the purged run lost its attributes: %v", info.Attributes)
	}
}

func TestADelayedStartWaitsForRecover(t *testing.T) {
	client := workflowClient(t, signupFlow{})
	ctx := client.Context()

	id, err := workflow.Delay(time.Hour).Start(ctx, signupFlow{Fail: true})
	if err != nil {
		t.Fatal(err)
	}
	info, _, _ := workflow.Find(ctx, id)
	if info.Status != workflow.Pending {
		t.Fatalf("the delayed run is %s, want pending", info.Status)
	}
	trialEnds := client.Now().Add(48 * time.Hour)
	later, err := workflow.DelayUntil(trialEnds).Start(ctx, signupFlow{})
	if err != nil {
		t.Fatal(err)
	}
	if info, _, _ := workflow.Find(ctx, later); !info.WakeAt.Equal(trialEnds) {
		t.Errorf("the run delayed until %s wakes at %s", trialEnds, info.WakeAt)
	}
	client.Command("workflow:recover").AssertSuccessful().AssertErrorOutputContains("No overdue workflow runs found.")

	client.Travel(time.Hour + time.Second)
	client.Command("workflow:recover").AssertSuccessful().AssertErrorOutputContains("1 workflow run woken.")
	info, _, _ = workflow.Find(ctx, id)
	if info.Status != workflow.Failed {
		t.Errorf("the recovered run is %s, want failed", info.Status)
	}
}

func TestAResumeURLResumesItsRunOnce(t *testing.T) {
	client := workflowClient(t, approvalFlow{})
	ctx := client.Context()

	id, err := workflow.Start(ctx, approvalFlow{Key: noteKey(t), Expense: 11})
	if err != nil {
		t.Fatal(err)
	}
	link, err := workflow.ResumeURL(ctx, decisionToken(11), "approved", workflow.Expires(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	path := link

	client.Head(path).AssertStatus(http.StatusMethodNotAllowed)
	client.Get(strings.Replace(path, "approved", "rejected", 1)).AssertStatus(http.StatusForbidden)
	info, _, _ := workflow.Find(ctx, id)
	if info.Status != workflow.Waiting {
		t.Fatalf("a rejected request resumed the run: %s", info.Status)
	}

	client.Get(path).AssertStatus(http.StatusAccepted)
	info, _, _ = workflow.Find(ctx, id)
	if info.Status != workflow.Completed || string(info.Output) != `"approved"` {
		t.Fatalf("the run is %s with %s, want completed with approved", info.Status, info.Output)
	}
	client.Get(path).AssertStatus(http.StatusNotFound)

	client.Travel(2 * time.Hour)
	client.Get(path).AssertStatus(http.StatusForbidden)
}

func TestAWebhookURLResumesItsRunWithTheBody(t *testing.T) {
	client := workflowClient(t, approvalFlow{})
	ctx := client.Context()

	id, err := workflow.Start(ctx, approvalFlow{Key: noteKey(t), Expense: 12})
	if err != nil {
		t.Fatal(err)
	}
	link, err := workflow.WebhookURL(ctx, decisionToken(12))
	if err != nil {
		t.Fatal(err)
	}
	path := link

	client.Do(httptest.NewRequest(http.MethodPost, path, strings.NewReader("{not json"))).AssertStatus(http.StatusBadRequest)
	client.PostJSON(path, "rejected").AssertStatus(http.StatusAccepted)
	info, _, _ := workflow.Find(ctx, id)
	if info.Status != workflow.Completed || string(info.Output) != `"rejected"` {
		t.Errorf("the run is %s with %s, want completed with rejected", info.Status, info.Output)
	}
}

func TestAResumeURLThroughARouteOfYourOwnAnswersWithItsHandler(t *testing.T) {
	client := laraveltest.New(t, laravel.Options{
		Workflows: []any{approvalFlow{}},
		Routes: laravel.Routes{Web: func(route *routing.Router, _ *config.Config) {
			route.Get("/expenses/{expense}/decided", func(r *web.Request) *web.Response {
				resume, err := workflow.Accept[decision](r)
				if err != nil {
					return web.Fail(err)
				}
				if resume.Outcome == workflow.ResumeNotFound {
					return web.Text("already decided")
				}

				return web.Text(fmt.Sprintf("expense %s %s", r.PathValue("expense"), resume.Value))
			}).Name("expenses.decided")
		}},
	})
	ctx := client.Context()

	if _, err := workflow.Start(ctx, approvalFlow{Key: noteKey(t), Expense: 13}); err != nil {
		t.Fatal(err)
	}
	link, err := workflow.ResumeURL(ctx, decisionToken(13), "approved", workflow.Through("expenses.decided", "expense", 13))
	if err != nil {
		t.Fatal(err)
	}
	path := link
	if !strings.Contains(path, "/expenses/13/decided?") {
		t.Fatalf("the URL is %s", path)
	}

	client.Get(path).AssertOK().AssertSee("expense 13 approved")
	client.Get(path).AssertOK().AssertSee("already decided")
}

func TestTheWorkflowCommandsListShowCancelRetryAndPruneRuns(t *testing.T) {
	client := workflowClient(t, signupFlow{}, approvalFlow{})
	ctx := client.Context()

	sleeping, err := workflow.Attribute("team", "7").Start(ctx, signupFlow{})
	if err != nil {
		t.Fatal(err)
	}
	failed, err := workflow.Start(ctx, signupFlow{Fail: true})
	if err != nil {
		t.Fatal(err)
	}
	waiting, err := workflow.Start(ctx, approvalFlow{Key: noteKey(t), Expense: 20})
	if err != nil {
		t.Fatal(err)
	}

	client.Command("workflow:list").AssertSuccessful().
		AssertOutputContains(string(sleeping)).AssertOutputContains(string(failed)).AssertOutputContains(string(waiting))
	client.Command("workflow:list --status failed --json").AssertSuccessful().
		AssertOutputContains(`"id":"` + string(failed) + `"`).AssertOutputMissing(string(sleeping))
	client.Command("workflow:list --attribute team=7").AssertSuccessful().
		AssertOutputContains(string(sleeping)).AssertOutputMissing(string(failed))
	client.Command("workflow:list --status sleeping").AssertFailed()
	client.Command("workflow:list --name nothing").AssertSuccessful().AssertErrorOutputContains("No workflow runs found.")

	client.Command("workflow:show " + string(sleeping)).AssertSuccessful().
		AssertOutputContains("Status    waiting").AssertOutputContains("Attribute team=7").AssertOutputContains("grace period")
	client.Command("workflow:show " + string(failed)).AssertSuccessful().AssertOutputContains("Error     the account couldn't be created")
	client.Command("workflow:show " + string(waiting) + " --json").AssertSuccessful().AssertOutputContains(`"kind":"wait"`)
	client.Command("workflow:show 0190a0a0-0000-7000-8000-000000000000").AssertFailed().
		AssertErrorOutputContains("no workflow run has the ID")

	client.Command("workflow:cancel --status waiting").AssertFailed()
	client.Command("workflow:cancel 1 --status waiting").AssertExitCode(2).
		AssertErrorOutputContains("give either the IDs of the runs to cancel or filters, not both\n\nUsage: ")
	client.Command("workflow:cancel").AssertExitCode(2).
		AssertErrorOutputContains("give the IDs of the runs to cancel, or select them with `--status`, `--name`, or `--attribute`\n\nUsage: ")
	client.Command("workflow:cancel --status completed").AssertExitCode(2).
		AssertErrorOutputContains("a run that has completed, failed, or been cancelled can't be cancelled\n\nUsage: ").
		AssertErrorOutputContains("For more information, try `--help`.")
	client.Command("workflow:cancel --name signup --force --reason closed").AssertSuccessful().
		AssertErrorOutputContains("Workflow run `" + string(sleeping) + "` cancelled.").AssertOutputMissing(string(failed))
	client.Command("workflow:show " + string(sleeping)).AssertOutputContains("Reason    closed")
	client.Command("workflow:cancel " + string(sleeping)).AssertFailed().AssertErrorOutputContains("has already ended")
	client.Command("workflow:cancel " + string(waiting)).AssertSuccessful()

	client.Command("workflow:retry " + string(sleeping)).AssertFailed().AssertErrorOutputContains("hasn't failed")
	client.Command("workflow:retry " + string(failed)).AssertSuccessful().AssertErrorOutputContains("retried.")
	info, _, _ := workflow.Find(ctx, failed)
	if info.Status != workflow.Failed {
		t.Errorf("the retried run is %s, want failed again", info.Status)
	}

	client.Command("workflow:prune").AssertSuccessful().AssertErrorOutputContains("No finished workflow runs found.")
	client.Travel(25 * time.Hour)
	client.Command("workflow:prune").AssertSuccessful().AssertErrorOutputContains("3 workflow runs deleted.")
	client.Command("workflow:list").AssertSuccessful().AssertErrorOutputContains("No workflow runs found.")
}

func TestTheFakeRecordsStartsInPlaceOfRunningThem(t *testing.T) {
	client := workflowClient(t, signupFlow{}, approvalFlow{})
	ctx := client.Context()
	started := workflowtest.New(client, workflowtest.Only(signupFlow{}))

	if _, err := workflow.OnQueue("onboarding").Start(ctx, signupFlow{Key: "a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.Start(ctx, approvalFlow{Key: noteKey(t), Expense: 30}); err != nil {
		t.Fatal(err)
	}

	started.AssertStarted(func(w signupFlow) bool { return w.Key == "a" })
	started.AssertStartedTimes[signupFlow](1)
	started.AssertNotStarted[approvalFlow]()
	if starts := started.Starts(); len(starts) != 1 || starts[0].Queue != "onboarding" || starts[0].Name != "signup" {
		t.Errorf("the fake recorded %+v", starts)
	}
	if _, found, _ := workflow.WaitingFor(ctx, decisionToken(30)); !found {
		t.Errorf("the run the fake doesn't record didn't start")
	}
}

// databaseWorkflows returns options whose workflows keep their runs in
// conn's database, in apptest_ tables it creates.
func databaseWorkflows(t *testing.T, cfg *config.Config, conn *db.DB, workflows ...any) laravel.Options {
	t.Helper()
	createWorkflowTables(t, conn, "apptest_")

	return laravel.Options{
		Config:        cfg,
		Drivers:       databaseDrivers,
		Workflows:     workflows,
		WorkflowStore: workflow.NewDatabaseStore(conn).WithPrefix("apptest_"),
	}
}

// createWorkflowTables creates the workflow store's tables, with the
// migration the guide shows, under prefix.
func createWorkflowTables(t *testing.T, conn *db.DB, prefix string) {
	t.Helper()
	ctx := t.Context()
	schema := conn.Schema()
	names := []string{"workflow_runs", "workflow_steps", "workflow_waits", "workflow_resumes", "workflow_attributes"}
	for _, name := range names {
		if err := schema.DropIfExists(ctx, prefix+name); err != nil {
			t.Fatal(err)
		}
	}
	tables := []func(table *db.Blueprint){
		func(table *db.Blueprint) {
			table.String("id").Length(36).Primary()
			table.String("workflow")
			table.LongText("input")
			table.LongText("context")
			table.String("connection")
			table.String("queue")
			table.String("status").Length(16)
			table.LongText("output").Nullable()
			table.Text("error").Nullable()
			table.Timestamp("wake_at").Nullable()
			table.Timestamp("leased_until").Nullable()
			table.String("lease_token").Length(36).Nullable()
			table.Timestamp("created_at")
			table.Timestamp("finished_at").Nullable()
			table.String("unique_key").Nullable().Unique()
			table.Boolean("purge_data").Default(false)
			table.Index("workflow", "id")
			table.Index("status", "wake_at")
			table.Index("finished_at")
		},
		func(table *db.Blueprint) {
			table.ID()
			table.String("run_id").Length(36)
			table.String("kind").Length(8)
			table.String("name")
			table.String("status").Length(16)
			table.Integer("tries")
			table.LongText("output").Nullable()
			table.Text("error").Nullable()
			table.Timestamp("wake_at").Nullable()
			table.Timestamp("started_at")
			table.Timestamp("finished_at").Nullable()
			table.Unique("run_id", "kind", "name")
		},
		func(table *db.Blueprint) {
			table.String("token").Primary()
			table.String("run_id").Length(36)
			table.Integer("number").Nullable()
			table.Timestamp("resumed_at").Nullable()
			table.Index("run_id")
		},
		func(table *db.Blueprint) {
			table.String("run_id").Length(36)
			table.String("token")
			table.BigInteger("number")
			table.LongText("value")
			table.Timestamp("created_at")
			table.Primary("run_id", "token", "number")
		},
		func(table *db.Blueprint) {
			table.String("run_id").Length(36)
			table.String("name")
			table.String("value")
			table.Primary("run_id", "name")
			table.Index("name", "value")
		},
	}
	for i, define := range tables {
		if err := schema.Create(ctx, prefix+names[i], define); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTheMemoryStoreKeepsTheStoreContract(t *testing.T) {
	workflowtest.StoreContract(t, t.Context(), workflow.NewMemoryStore())
}

func TestTheDatabaseStoreKeepsTheStoreContract(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		createWorkflowTables(t, conn, "apptest_")
		ctx := laraveltest.New(t, laravel.Options{Config: cfg, Drivers: databaseDrivers}).Context()

		workflowtest.StoreContract(t, ctx, workflow.NewDatabaseStore(conn).WithPrefix("apptest_"))
	})
}

func TestARunInTheDatabaseStoreSurvivesANewApplication(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		cfg.Queue.Default = "sync"
		options := databaseWorkflows(t, cfg, conn, checkoutFlow{}, approvalFlow{})
		key := noteKey(t)
		client := laraveltest.New(t, options)
		ctx := client.Context()

		id, err := workflow.Attribute("order", "5").Start(ctx, checkoutFlow{Key: key, FailCharge: 1})
		if err != nil {
			t.Fatal(err)
		}
		waiting, err := workflow.Start(ctx, approvalFlow{Key: key, Expense: 40})
		if err != nil {
			t.Fatal(err)
		}

		later := laraveltest.New(t, options)
		later.TravelTo(client.Now().Add(time.Hour))
		later.Command("workflow:recover").AssertSuccessful().AssertErrorOutputContains("1 workflow run woken.")
		later.Command("workflow:show " + string(id)).AssertSuccessful().
			AssertOutputContains("Status    waiting").AssertOutputContains("Attribute order=5").AssertOutputContains("sleep 1")
		if _, err := workflow.Resume(later.Context(), decisionToken(40), "approved"); err != nil {
			t.Fatal(err)
		}
		later.Travel(25 * time.Hour)
		later.Command("workflow:recover").AssertSuccessful()

		ctx = later.Context()
		info, _, err := workflow.Find(ctx, id)
		if err != nil || info.Status != workflow.Completed || string(info.Output) != `"re_1"` {
			t.Errorf("the checkout is %s with %s, %v, want completed with re_1", info.Status, info.Output, err)
		}
		if step, _ := info.Step(workflow.KindStep, "charge"); step.Tries != 2 {
			t.Errorf("the charge was tried %d times, want 2", step.Tries)
		}
		decided, _, err := workflow.Find(ctx, waiting)
		if err != nil || decided.Status != workflow.Completed || string(decided.Output) != `"approved"` {
			t.Errorf("the approval is %s with %s, %v, want completed with approved", decided.Status, decided.Output, err)
		}
		if got := strings.Count(strings.Join(noted(key), ","), "ship"); got != 1 {
			t.Errorf("the checkout shipped %d times", got)
		}
	})
}

func TestAStartInATransactionWaitsForTheCommit(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		cfg.Queue.Default = "sync"
		client := laraveltest.New(t, databaseWorkflows(t, cfg, conn, signupFlow{}))
		ctx := client.Context()

		rollback := errors.New("roll back")
		err := db.Transaction(ctx, func(ctx context.Context) error {
			started, err := workflow.StartOnce(ctx, "users.1", signupFlow{})
			if err != nil || started.Outcome != workflow.StartedOnCommit {
				t.Errorf("StartOnce in a transaction returned %+v, %v, want StartedOnCommit", started, err)
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatal(err)
		}
		client.Command("workflow:list").AssertErrorOutputContains("No workflow runs found.")

		var id workflow.RunID
		if err := db.Transaction(ctx, func(ctx context.Context) error {
			started, err := workflow.StartOnce(ctx, "users.1", signupFlow{})
			id = started.ID
			return err
		}); err != nil {
			t.Fatal(err)
		}
		info, found, err := workflow.Find(ctx, id)
		if err != nil || !found || info.Status != workflow.Waiting {
			t.Errorf("the committed run is %+v, %v, %v, want waiting", info, found, err)
		}

		fake := workflowtest.New(client)
		if err := db.Transaction(ctx, func(ctx context.Context) error {
			started, err := workflow.StartOnce(ctx, "users.2", signupFlow{})
			if started.Outcome != workflow.StartedOnCommit {
				t.Errorf("faked StartOnce returned %q, want StartedOnCommit", started.Outcome)
			}
			fake.AssertNothingStarted()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		fake.AssertStartedTimes[signupFlow](1)
	})
}

func TestAWorkerAdvancesARunThroughTheDatabaseQueue(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		client := laraveltest.New(t, databaseWorkflows(t, cfg, conn, checkoutFlow{}))
		ctx := client.Context()
		key := noteKey(t)

		id, err := workflow.Start(ctx, checkoutFlow{Key: key})
		if err != nil {
			t.Fatal(err)
		}
		client.AssertDatabaseCount("apptest_jobs", 1)
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		info, _, _ := workflow.Find(ctx, id)
		if info.Status != workflow.Waiting {
			t.Fatalf("the run is %s after its first advance, want waiting", info.Status)
		}
		client.AssertDatabaseCount("apptest_jobs", 1)

		client.Travel(24*time.Hour + time.Minute)
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		info, _, _ = workflow.Find(ctx, id)
		if info.Status != workflow.Completed {
			t.Errorf("the run is %s after its sleep, want completed", info.Status)
		}
		client.AssertDatabaseCount("apptest_jobs", 0)
	})
}

// holdingFlow runs a step that holds one of the database's connections for
// two minutes.
type holdingFlow struct {
	Key string `json:"key"`
}

func (h holdingFlow) Handle(run *workflow.Run) error {
	return run.Do("export", func(ctx context.Context) error {
		note(h.Key, "export")
		return holdConnection(ctx)
	}, workflow.Timeout(5*time.Minute))
}

func TestARunKeepsItsLeaseWhileStepsHoldEveryConnection(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		createWorkflowTables(t, conn, "")
		cfg.Workflow.Store = "database"
		key := noteKey(t)
		outlastTheLease(t, laravel.Options{Config: cfg, Drivers: databaseDrivers, Workflows: []any{holdingFlow{}}}, func(ctx context.Context) error {
			for range 3 {
				if _, err := workflow.Start(ctx, holdingFlow{Key: key}); err != nil {
					return err
				}
			}
			return nil
		})

		if got := noted(key); len(got) != 3 {
			t.Errorf("the 3 runs' steps ran %d times, want each once", len(got))
		}
		if got, err := db.Table("workflow_runs").On(conn).Where("status", "=", "completed").Count(t.Context()); got != 3 || err != nil {
			t.Errorf("%d runs completed, %v, want 3", got, err)
		}
		assertCount(t, conn, "apptest_failed_jobs", 0)
		assertCount(t, conn, "apptest_jobs", 0)
	})
}

// slowFlow runs a step that outlives its timeout, and notes the try it ran
// as.
type slowFlow struct {
	Key string `json:"key"`
}

func (s slowFlow) Handle(run *workflow.Run) error {
	return run.Do("call the slow API", func(ctx context.Context) error {
		attempt := workflow.CurrentStep(ctx)
		note(s.Key, fmt.Sprintf("%s try %d", attempt.Key[len(run.ID())+1:], attempt.Number))
		<-ctx.Done()

		return ctx.Err()
	}, workflow.Tries(1), workflow.Timeout(20*time.Millisecond))
}

func TestAStepFailsWhenItOutlivesItsTimeout(t *testing.T) {
	client := workflowClient(t, slowFlow{})

	key := noteKey(t)
	workflowtest.Start(client, slowFlow{Key: key}).AssertFailedWith("the step ran longer than its timeout of 20ms")
	if got := strings.Join(noted(key), ","); got != "call the slow API try 1" {
		t.Errorf("the step noted %q", got)
	}
}

func TestStartingAndResumingARunContinueTheCallersTrace(t *testing.T) {
	options := laravel.Options{Workflows: []any{approvalFlow{}}}
	options.Routes.Web = func(route *routing.Router, _ *config.Config) {
		route.Post("/expenses", func(r *web.Request) *web.Response {
			if _, err := workflow.Start(r, approvalFlow{Key: noteKey(t), Expense: 9}); err != nil {
				return web.Fail(err)
			}

			return web.NoContent()
		})
		route.Post("/expenses/approve", func(r *web.Request) *web.Response {
			if _, err := workflow.Resume(r, decisionToken(9), "approved"); err != nil {
				return web.Fail(err)
			}

			return web.NoContent()
		})
	}
	exporter := traced(&options)
	client := laraveltest.New(t, options)

	client.Post("/expenses", nil).AssertNoContent()
	client.Post("/expenses/approve", nil).AssertNoContent()

	spans := exporter.GetSpans()
	var advances []tracetest.SpanStub
	for _, span := range spans {
		if span.Name == "workflow go.laravel.com_test.approvalFlow" {
			advances = append(advances, span)
		}
	}
	if len(advances) != 2 {
		t.Fatalf("got %d advance spans, want one for the start and one for the resume", len(advances))
	}
	started, approved := spanNamed(t, spans, "POST /expenses"), spanNamed(t, spans, "POST /expenses/approve")
	if advances[0].SpanContext.TraceID() != started.SpanContext.TraceID() {
		t.Errorf("the first advance is in trace %s, want the starting request's %s", advances[0].SpanContext.TraceID(), started.SpanContext.TraceID())
	}
	if advances[1].SpanContext.TraceID() != approved.SpanContext.TraceID() {
		t.Errorf("the resumed advance is in trace %s, want the resuming request's %s", advances[1].SpanContext.TraceID(), approved.SpanContext.TraceID())
	}
	stepSpan := spanNamed(t, spans, "step notify approver")
	assertChild(t, stepSpan, advances[0])
	if got := attr(stepSpan, "workflow.attempt").AsInt64(); got != 1 {
		t.Errorf("workflow.attempt = %d, want 1", got)
	}
}

type loggedFlow struct {
	Key string `json:"key"`
}

func (f loggedFlow) Handle(run *workflow.Run) (string, error) {
	_, err := run.Step("charge", func(ctx context.Context) (string, error) {
		slog.InfoContext(ctx, "charging card", "amount", 4999)
		if note(f.Key, "charge") == 1 {
			return "", errors.New("gateway timeout")
		}

		return "paid", nil
	}, workflow.Tries(2), workflow.Backoff(time.Second))
	if err != nil {
		return "", err
	}

	return "done", nil
}

func TestWorkflowStepsTagLogLinesAndRetryWarnings(t *testing.T) {
	base := t.TempDir()
	cfg := laraveltest.Config()
	cfg.App.BasePath = base
	cfg.Log.Channels = []config.LogChannel{{Name: "daily", Level: slog.LevelInfo, Format: "json"}}

	var appLogger *slog.Logger
	app, err := laravel.New(laravel.Options{
		Config:    cfg,
		Workflows: []any{loggedFlow{}},
		LogHandler: func(next slog.Handler, _ *config.Env) (slog.Handler, error) {
			appLogger = slog.New(next)
			return next, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	prev := slog.Default()
	slog.SetDefault(appLogger)
	defer slog.SetDefault(prev)

	ctx := app.Context(context.Background())
	runID, err := workflow.Start(ctx, loggedFlow{Key: noteKey(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}

	today := filepath.Join(base, "storage", "logs", "laravel-"+time.Now().Format(time.DateOnly)+".log")
	written, err := os.ReadFile(today)
	if err != nil {
		t.Fatal(err)
	}

	var stepLog, retryLog map[string]any
	for raw := range strings.Lines(string(written)) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			t.Fatalf("invalid JSON line %q: %v", raw, err)
		}
		switch entry["message"] {
		case "charging card":
			stepLog = entry
		case "a workflow step failed and will be tried again":
			retryLog = entry
		}
	}

	if stepLog == nil {
		t.Fatalf("missing step log line in:\n%s", written)
	}
	if stepLog["workflow"] != "go.laravel.com_test.loggedFlow" || stepLog["workflow_run"] != string(runID) ||
		stepLog["step"] != "charge" || stepLog["attempt"] != float64(1) || stepLog["amount"] != float64(4999) {
		t.Errorf("step log = %v", stepLog)
	}

	if retryLog == nil {
		t.Fatalf("missing retry warning line in:\n%s", written)
	}
	if retryLog["level"] != "warning" || retryLog["workflow"] != "go.laravel.com_test.loggedFlow" ||
		retryLog["workflow_run"] != string(runID) || retryLog["step"] != "charge" ||
		retryLog["attempt"] != float64(1) || retryLog["error"] != "gateway timeout" {
		t.Errorf("retry warning = %v", retryLog)
	}
	if _, hasTry := retryLog["try"]; hasTry {
		t.Errorf("retry warning still has 'try': %v", retryLog)
	}
}

type immediateTimeoutFlow struct {
	Expense        int   `json:"expense"`
	TimeoutSeconds int64 `json:"timeout_seconds"`
}

func (f immediateTimeoutFlow) Handle(run *workflow.Run) (string, error) {
	timeout := time.Duration(f.TimeoutSeconds) * time.Second
	d, ok, err := run.WaitWithin(decisionToken(f.Expense), timeout)
	if err != nil {
		return "", err
	}
	if ok {
		return "wait:" + string(d), nil
	}
	v, ok, err := run.Inbox(votes(f.Expense)).NextWithin(timeout)
	if err != nil {
		return "", err
	}
	if ok {
		return fmt.Sprintf("inbox:%d", v), nil
	}

	return "timed out", nil
}

func TestWaitWithinAndNextWithinTimeOutImmediatelyWhenDurationIsNonPositive(t *testing.T) {
	client := workflowClient(t, immediateTimeoutFlow{})

	run := workflowtest.Start(client, immediateTimeoutFlow{Expense: 60, TimeoutSeconds: 0}).AssertCompletedWith("timed out")
	if step, _ := run.Info().Step(workflow.KindWait, string(decisionToken(60))); !step.TimedOut {
		t.Errorf("zero-duration WaitWithin didn't record TimedOut: %+v", step)
	}
	workflowtest.Start(client, immediateTimeoutFlow{Expense: 61, TimeoutSeconds: -1}).AssertCompletedWith("timed out")

	ctx := client.Context()
	id, err := workflow.ClaimToken(decisionToken(62)).Delay(time.Hour).Start(ctx, immediateTimeoutFlow{Expense: 62, TimeoutSeconds: 0})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.Resume(ctx, decisionToken(62), "approved"); err != nil {
		t.Fatal(err)
	}
	client.Travel(time.Hour + time.Second)
	client.Command("workflow:recover").AssertSuccessful()
	if info, _, _ := workflow.Find(ctx, id); info.Status != workflow.Completed || string(info.Output) != `"wait:approved"` {
		t.Errorf("a zero-duration WaitWithin with a value already queued returned %s with %s, want wait:approved", info.Status, info.Output)
	}
}

type parallelEarlyReturnFlow struct {
	Panic bool `json:"panic"`
}

func (f parallelEarlyReturnFlow) Handle(run *workflow.Run) error {
	if f.Panic {
		started := make(chan struct{})
		_ = run.Go("slow", func(context.Context) (int, error) {
			close(started)
			return 0, errors.New("temporary outage")
		}, workflow.Tries(3), workflow.Backoff(time.Minute))
		<-started
		panic("boom")
	}

	firstReady := make(chan struct{})
	first := run.Go("first", func(context.Context) (int, error) {
		close(firstReady)
		return 0, workflow.Fatal(errors.New("declined"))
	})
	second := run.Go("second", func(context.Context) (int, error) {
		<-firstReady
		return 0, errors.New("temporary outage")
	}, workflow.Tries(3), workflow.Backoff(time.Minute))
	if _, err := first.Wait(); err != nil {
		return err
	}
	_, err := second.Wait()

	return err
}

func TestHandleReturnOrPanicIsNotOverriddenByASuspendedParallelTask(t *testing.T) {
	client := workflowClient(t, parallelEarlyReturnFlow{})

	workflowtest.Start(client, parallelEarlyReturnFlow{}).AssertFailedWith("declined")
	workflowtest.Start(client, parallelEarlyReturnFlow{Panic: true}).AssertFailedWith("the workflow panicked: boom")
}

func TestCancellingARunRestoresItsContextValuesForListeners(t *testing.T) {
	var gotTenant slog.Value
	var gotImpersonator int64
	client := laraveltest.New(t, laravel.Options{
		Workflows: []any{approvalFlow{}},
		Listeners: []laravel.Listener{
			laravel.Listen(func(ctx context.Context, _ workflow.RunCancelled) error {
				gotTenant, _ = log.Value(ctx, "tenant")
				gotImpersonator, _ = log.Hidden[int64](ctx, "impersonator")
				return nil
			}),
		},
	})

	startCtx := log.WithHidden(log.With(client.Context(), "tenant", "acme"), "impersonator", int64(7))
	id, err := workflow.PurgeWhenFinished().Start(startCtx, approvalFlow{Key: noteKey(t), Expense: 70})
	if err != nil {
		t.Fatal(err)
	}

	cancelCtx := log.With(client.Context(), "tenant", "admin")
	cancelled, err := workflow.Cancel(cancelCtx, id, "closed")
	if err != nil || !cancelled {
		t.Fatalf("Cancel returned %v, %v", cancelled, err)
	}
	if gotTenant.String() != "acme" || gotImpersonator != 7 {
		t.Errorf("RunCancelled listener saw tenant=%s impersonator=%d, want acme and 7", gotTenant, gotImpersonator)
	}
}

func TestRunInfoWaitingForIsEmptyOnceARunEnds(t *testing.T) {
	client := workflowClient(t, approvalFlow{})
	ctx := client.Context()

	id, err := workflow.Start(ctx, approvalFlow{Key: noteKey(t), Expense: 71})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.Cancel(ctx, id, "closed"); err != nil {
		t.Fatal(err)
	}
	info, found, err := workflow.Find(ctx, id)
	if err != nil || !found {
		t.Fatalf("Find returned %v, %v", found, err)
	}
	if waiting := info.WaitingFor(); len(waiting) != 0 {
		t.Errorf("cancelled run reports WaitingFor = %v, want empty", waiting)
	}
}

type takeoverGate struct {
	attempts       atomic.Int32
	firstEntered   chan struct{}
	firstContinue  chan struct{}
	secondEntered  chan struct{}
	secondContinue chan struct{}
}

var takeoverGates sync.Map

type fencedFlow struct {
	Key string `json:"key"`
}

func (fencedFlow) WorkflowName() string { return "fenced.run" }

func (f fencedFlow) Handle(run *workflow.Run) (string, error) {
	v, ok := takeoverGates.Load(f.Key)
	if !ok {
		return "", fmt.Errorf("missing takeover gate for %s", f.Key)
	}
	gate := v.(*takeoverGate)
	label, err := run.Step("work", func(_ context.Context) (string, error) {
		if gate.attempts.Add(1) == 1 {
			close(gate.firstEntered)
			<-gate.firstContinue
			return "stale", nil
		}
		close(gate.secondEntered)
		<-gate.secondContinue
		return "current", nil
	})
	if err != nil {
		return "", err
	}
	run.SetAttribute("writer", label)

	return label, nil
}

func TestAStaleAdvanceWhoseLeaseWasTakenOverCannotOverwriteTheRun(t *testing.T) {
	eachDatabase(t, func(t *testing.T, cfg *config.Config, conn *db.DB) {
		useQueueTables(t, cfg, conn)
		client := laraveltest.New(t, databaseWorkflows(t, cfg, conn, fencedFlow{}))
		ctx := client.Context()
		events := eventtest.New(client)

		key := noteKey(t)
		gate := &takeoverGate{
			firstEntered:   make(chan struct{}),
			firstContinue:  make(chan struct{}),
			secondEntered:  make(chan struct{}),
			secondContinue: make(chan struct{}),
		}
		takeoverGates.Store(key, gate)
		t.Cleanup(func() { takeoverGates.Delete(key) })

		id, err := workflow.Start(ctx, fencedFlow{Key: key})
		if err != nil {
			t.Fatal(err)
		}

		firstDone := make(chan struct{})
		go func() {
			defer close(firstDone)
			client.Command("queue:work --stop-when-empty --max-jobs 1").AssertSuccessful()
		}()
		<-gate.firstEntered

		// Simulate the first worker stalling past its lease, so recovery queues another advance.
		expired := time.Unix(1_000_000_000, 0).UTC()
		if _, err := db.Table("apptest_workflow_runs").On(conn.Writer()).
			Where("id", "=", string(id)).
			Update(ctx, db.Values{"leased_until": expired}); err != nil {
			t.Fatal(err)
		}
		client.Command("workflow:recover").AssertSuccessful()

		secondDone := make(chan struct{})
		go func() {
			defer close(secondDone)
			client.Command("queue:work --stop-when-empty --max-jobs 1").AssertSuccessful()
		}()
		<-gate.secondEntered

		// Release the stale worker while the second worker still holds the run as Running.
		close(gate.firstContinue)
		<-firstDone

		during, found, err := workflow.Find(ctx, id)
		if err != nil || !found {
			t.Fatalf("Find during overlap returned %v, %v", found, err)
		}
		if during.Status != workflow.Running {
			t.Fatalf("stale worker changed run status to %s, want running", during.Status)
		}
		if len(during.Steps) != 0 {
			t.Fatalf("stale worker recorded steps %+v, want none", during.Steps)
		}
		if len(during.Attributes) != 0 {
			t.Fatalf("stale worker wrote attributes %+v, want none", during.Attributes)
		}

		close(gate.secondContinue)
		<-secondDone

		finished, found, err := workflow.Find(ctx, id)
		if err != nil || !found {
			t.Fatalf("Find after completion returned %v, %v", found, err)
		}
		if finished.Status != workflow.Completed || string(finished.Output) != `"current"` {
			t.Fatalf("finished run is %s with output %s, want completed with \"current\"", finished.Status, finished.Output)
		}
		if finished.Attributes["writer"] != "current" {
			t.Fatalf("finished attributes = %+v, want writer=current", finished.Attributes)
		}
		outputs, err := db.Table("apptest_workflow_steps").On(conn.Writer()).
			Where("run_id", "=", string(id)).
			Where("name", "=", "work").
			Pluck[string](ctx, "output")
		if err != nil {
			t.Fatal(err)
		}
		if len(outputs) != 1 || outputs[0] != `"current"` {
			t.Fatalf("recorded step outputs = %v, want [\"current\"]", outputs)
		}
		events.AssertDispatchedTimes[workflow.RunCompleted](1)
	})
}

type cancelDuringStepFlow struct {
	Key string `json:"key"`
}

func (f cancelDuringStepFlow) Handle(run *workflow.Run) error {
	return run.Do("work", func(ctx context.Context) error {
		if _, err := workflow.Cancel(ctx, run.ID(), "closed"); err != nil {
			return err
		}

		return errors.New("aborted mid-step")
	})
}

func TestACancelledStepDoesNotLogARetryWarning(t *testing.T) {
	base := t.TempDir()
	cfg := laraveltest.Config()
	cfg.App.BasePath = base
	cfg.Log.Channels = []config.LogChannel{{Name: "daily", Level: slog.LevelInfo, Format: "json"}}

	app, err := laravel.New(laravel.Options{
		Config:    cfg,
		Workflows: []any{cancelDuringStepFlow{}},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := app.Context(context.Background())
	id, err := workflow.Start(ctx, cancelDuringStepFlow{Key: noteKey(t)})
	if err != nil {
		t.Fatal(err)
	}
	info, found, err := workflow.Find(ctx, id)
	if err != nil || !found || info.Status != workflow.Cancelled {
		t.Fatalf("Find returned %+v, %v, %v, want cancelled", info, found, err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}

	today := filepath.Join(base, "storage", "logs", "laravel-"+time.Now().Format(time.DateOnly)+".log")
	written, err := os.ReadFile(today)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if strings.Contains(string(written), "a workflow step failed and will be tried again") {
		t.Fatalf("cancelled run logged a spurious retry warning:\n%s", written)
	}
}

type generatedTokenFlow struct {
	Key string `json:"key"`
}

func (f generatedTokenFlow) Handle(run *workflow.Run) (string, error) {
	token := run.NewToken[string]()
	return run.WaitFor(token)
}

func TestRunNewTokenGeneratesDeterministicTokens(t *testing.T) {
	app, err := laravel.New(laravel.Options{
		Config:    laraveltest.Config(),
		Workflows: []any{generatedTokenFlow{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = app.Close() }()

	ctx := app.Context(t.Context())
	id, err := workflow.Start(ctx, generatedTokenFlow{Key: noteKey(t)})
	if err != nil {
		t.Fatal(err)
	}

	token := workflow.Token[string](string(id) + ".1")
	if resumed, err := workflow.Resume(ctx, token, "approved"); err != nil || resumed != workflow.ResumeDelivered {
		t.Fatalf("Resume = (%v, %v), want (%v, nil)", resumed, err, workflow.ResumeDelivered)
	}
	info, found, err := workflow.Find(ctx, id)
	if err != nil || !found || info.Status != workflow.Completed || string(info.Output) != `"approved"` {
		t.Fatalf("Find = (%+v, %v, %v), want completed with approved", info, found, err)
	}
}
