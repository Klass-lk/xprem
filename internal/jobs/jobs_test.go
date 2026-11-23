package jobs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"xprem/internal/database"
	"xprem/internal/database/postgres/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.RunSerialized(m)) }

// testClient connects to TEST_DATABASE_URL, migrated to at least the
// background_jobs migration, and empties the queue.
func testClient(t *testing.T) *Client {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	engine, err := database.NewPostgresEngine(ctx, database.Config{
		ConnStr: url, MaxConns: 20, MaxConnLifetime: time.Hour, MaxConnIdleTime: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(engine.Close)
	for _, table := range []string{"background_jobs", "background_job_schedules", "distributed_locks"} {
		if _, err := engine.Pool.Exec(ctx, "DELETE FROM "+table); err != nil {
			t.Fatal(err)
		}
	}
	client, err := NewClient(engine)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

type testArgs struct {
	Scope string `json:"scope" jobs:"unique"`
	Note  string `json:"note"`
}

func (testArgs) Kind() string { return "test-job" }
func (testArgs) InsertOpts() InsertOpts {
	return InsertOpts{MaxAttempts: 3, Unique: true}
}

type funcWorker struct {
	WorkerDefaults[testArgs]
	work func(ctx context.Context, job *Job[testArgs]) error
}

func (w *funcWorker) Work(ctx context.Context, job *Job[testArgs]) error { return w.work(ctx, job) }

func waitForState(t *testing.T, client *Client, id string, want string, within time.Duration) *JobRow {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		job, err := client.Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if job != nil && job.State == want {
			return job
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s: state %v, want %s", id, job, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestJobRunsAndRecordsOutput(t *testing.T) {
	client := testClient(t)
	AddWorker(client.Workers(), &funcWorker{work: func(ctx context.Context, job *Job[testArgs]) error {
		tracker := NewTracker(job.ID)
		tracker.Succeed(ctx)
		tracker.Skip(ctx, "skipped "+job.Args.Note)
		return nil
	}})
	ctx := context.Background()
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer client.Stop()

	id, err := client.Enqueue(ctx, testArgs{Scope: "a", Note: "one"})
	if err != nil {
		t.Fatal(err)
	}
	job := waitForState(t, client, id, stateCompleted, 5*time.Second)
	out := OutputOf(job)
	if out.Processed != 2 || out.Succeeded != 1 || len(out.Warnings) != 1 || out.Warnings[0] != "skipped one" {
		t.Fatalf("output %+v", out)
	}
	if UIState(job) != StateDone || job.Attempt != 1 {
		t.Fatalf("state %s attempt %d", UIState(job), job.Attempt)
	}
	latest, err := client.LatestByArg(ctx, "test-job", "scope", "a")
	if err != nil || latest == nil || fmt.Sprint(latest.ID) != id {
		t.Fatalf("LatestByArg = %v, %v", latest, err)
	}
}

func TestUniqueWhileLive(t *testing.T) {
	client := testClient(t)
	ctx := context.Background()
	if err := client.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Enqueue(ctx, testArgs{Scope: "u", Note: "first"}); err != nil {
		t.Fatal(err)
	}
	// Same unique field, different non-unique field: still the same work.
	if _, err := client.Enqueue(ctx, testArgs{Scope: "u", Note: "second"}); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("duplicate enqueue: %v", err)
	}
	if _, err := client.Enqueue(ctx, testArgs{Scope: "other"}); err != nil {
		t.Fatalf("different scope: %v", err)
	}
}

func TestRetryThenSucceed(t *testing.T) {
	client := testClient(t)
	var attempts atomic.Int32
	AddWorker(client.Workers(), &funcWorker{work: func(ctx context.Context, job *Job[testArgs]) error {
		if attempts.Add(1) == 1 {
			return errors.New("transient")
		}
		return nil
	}})
	ctx := context.Background()
	_ = client.Start(ctx)
	defer client.Stop()
	id, err := client.Enqueue(ctx, testArgs{Scope: "r"})
	if err != nil {
		t.Fatal(err)
	}
	waitForState(t, client, id, stateRetryable, 3*time.Second)
	job := waitForState(t, client, id, stateCompleted, 5*time.Second)
	if job.Attempt != 2 || len(job.Errors) != 1 || job.Errors[0].Error != "transient" {
		t.Fatalf("attempt %d errors %+v", job.Attempt, job.Errors)
	}
}

func TestJobCancelIsNotRetried(t *testing.T) {
	client := testClient(t)
	AddWorker(client.Workers(), &funcWorker{work: func(ctx context.Context, job *Job[testArgs]) error {
		return JobCancel(errors.New("cannot ever work"))
	}})
	ctx := context.Background()
	_ = client.Start(ctx)
	defer client.Stop()
	id, _ := client.Enqueue(ctx, testArgs{Scope: "c"})
	job := waitForState(t, client, id, stateCancelled, 5*time.Second)
	if job.Attempt != 1 || UIState(job) != StateCanceled {
		t.Fatalf("attempt %d state %s", job.Attempt, UIState(job))
	}
}

func TestCancelRunningJob(t *testing.T) {
	client := testClient(t)
	started := make(chan struct{})
	AddWorker(client.Workers(), &funcWorker{work: func(ctx context.Context, job *Job[testArgs]) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}})
	ctx := context.Background()
	_ = client.Start(ctx)
	defer client.Stop()
	id, _ := client.Enqueue(ctx, testArgs{Scope: "cr"})
	<-started
	running, _ := client.Get(ctx, id)
	if running.State != stateRunning {
		t.Fatalf("state %s", running.State)
	}
	found, err := client.Cancel(ctx, id)
	if !found || err != nil {
		t.Fatalf("cancel: %v %v", found, err)
	}
	requested, _ := client.Get(ctx, id)
	if !CancelRequested(requested) && requested.State != stateCancelled {
		t.Fatalf("cancel not recorded: %+v", requested)
	}
	waitForState(t, client, id, stateCancelled, 5*time.Second)
	if found, _ := client.Cancel(ctx, "999999999"); found {
		t.Fatal("unknown job reported found")
	}
}

type periodicArgs struct{}

func (periodicArgs) Kind() string { return "test-periodic" }
func (periodicArgs) InsertOpts() InsertOpts {
	return InsertOpts{MaxAttempts: 1, Unique: true}
}

type periodicWorker struct {
	WorkerDefaults[periodicArgs]
	runs *atomic.Int32
}

func (w *periodicWorker) Work(context.Context, *Job[periodicArgs]) error {
	w.runs.Add(1)
	return nil
}

func TestPeriodicRunsOnceAcrossReplicas(t *testing.T) {
	client := testClient(t)
	var runs atomic.Int32
	AddWorker(client.Workers(), &periodicWorker{runs: &runs})
	client.AddPeriodic(NewPeriodicJob(time.Hour, func() JobArgs { return periodicArgs{} }, true))

	// Three replicas start together; the run is due once.
	var replicas []*executor
	for i := 0; i < 3; i++ {
		e := newExecutor(client.pool, client.workers, client.queues(false), client.periodic)
		e.owner = fmt.Sprintf("replica-%d", i)
		e.start()
		replicas = append(replicas, e)
	}
	time.Sleep(3 * time.Second)
	for _, e := range replicas {
		_ = e.stop(context.Background())
	}
	if runs.Load() != 1 {
		t.Fatalf("periodic job ran %d times, want 1", runs.Load())
	}
}

func TestConcurrentReplicasClaimEachJobOnce(t *testing.T) {
	client := testClient(t)
	var mu sync.Mutex
	seen := map[int64]int{}
	AddWorker(client.Workers(), &funcWorker{work: func(ctx context.Context, job *Job[testArgs]) error {
		mu.Lock()
		seen[job.ID]++
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		return nil
	}})
	ctx := context.Background()
	_ = client.Prepare(ctx)
	const total = 60
	for i := 0; i < total; i++ {
		if _, err := client.Enqueue(ctx, testArgs{Scope: fmt.Sprintf("job-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	var replicas []*executor
	for i := 0; i < 3; i++ {
		e := newExecutor(client.pool, client.workers, client.queues(false), nil)
		e.owner = fmt.Sprintf("replica-%d", i)
		e.start()
		replicas = append(replicas, e)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		var left int
		_ = client.pool.QueryRow(ctx, `SELECT count(*) FROM background_jobs WHERE state <> 'completed'`).Scan(&left)
		if left == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, e := range replicas {
		_ = e.stop(context.Background())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != total {
		t.Fatalf("%d jobs ran, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %d ran %d times", id, n)
		}
	}
}

func TestAbandonedJobIsReclaimed(t *testing.T) {
	client := testClient(t)
	var runs atomic.Int32
	AddWorker(client.Workers(), &funcWorker{work: func(ctx context.Context, job *Job[testArgs]) error {
		runs.Add(1)
		return nil
	}})
	ctx := context.Background()
	_ = client.Prepare(ctx)
	id, _ := client.Enqueue(ctx, testArgs{Scope: "abandoned"})
	// A replica claimed it and died: running, with a lapsed claim.
	if _, err := client.pool.Exec(ctx, `UPDATE background_jobs SET state = 'running', attempt = 1,
		attempted_by = 'dead-replica', lease_expires_at = now() - interval '1 second' WHERE id = $1::bigint`, id); err != nil {
		t.Fatal(err)
	}
	_ = client.Start(ctx)
	defer client.Stop()
	job := waitForState(t, client, id, stateCompleted, 5*time.Second)
	if job.Attempt != 2 || runs.Load() != 1 {
		t.Fatalf("attempt %d runs %d", job.Attempt, runs.Load())
	}
}

func TestDrainWorksDueJobsThenReturns(t *testing.T) {
	client := testClient(t)
	var runs atomic.Int32
	AddWorker(client.Workers(), &funcWorker{work: func(ctx context.Context, job *Job[testArgs]) error {
		runs.Add(1)
		return nil
	}})
	ctx := context.Background()
	_ = client.Prepare(ctx)
	for i := 0; i < 5; i++ {
		_, _ = client.Enqueue(ctx, testArgs{Scope: fmt.Sprintf("drain-%d", i)})
	}
	drainCtx, cancel := context.WithTimeout(ctx, 2*time.Minute+drainStopMargin)
	defer cancel()
	if err := client.Drain(drainCtx); err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 5 {
		t.Fatalf("drained %d jobs, want 5", runs.Load())
	}
}
