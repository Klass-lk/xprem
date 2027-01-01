package jobs

import (
	"context"
	"encoding/json"
	"log"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Output struct {
	Processed int      `json:"processed"`
	Succeeded int      `json:"succeeded"`
	Warnings  []string `json:"warnings,omitempty"`
}

func OutputOf(job *JobRow) Output {
	var out Output
	if raw := job.Output(); raw != nil {
		_ = json.Unmarshal(raw, &out)
	}
	return out
}

// jobContext is what a running job's context carries, so its body can record
// output without being handed the client.
type jobContext struct {
	pool *pgxpool.Pool
	id   int64
}

type jobContextKey struct{}

// RecordOutput stores v as the running job's output; a no-op outside a job.
func RecordOutput(ctx context.Context, v any) error {
	job, ok := ctx.Value(jobContextKey{}).(*jobContext)
	if !ok {
		return nil
	}
	encoded, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = job.pool.Exec(ctx, `UPDATE background_jobs SET output = $2 WHERE id = $1`, job.id, encoded)
	return err
}

// Tracker counts a job's work items and persists each move as the job's output.
type Tracker struct {
	jobId int64
	mu    sync.Mutex
	out   Output
}

func NewTracker(jobId int64) *Tracker {
	return &Tracker{jobId: jobId}
}

func (t *Tracker) Succeed(ctx context.Context) {
	t.mu.Lock()
	t.out.Processed++
	t.out.Succeeded++
	current := t.out
	t.mu.Unlock()
	t.persist(ctx, current)
}

func (t *Tracker) Skip(ctx context.Context, reason string) {
	t.mu.Lock()
	t.out.Processed++
	t.out.Warnings = append(t.out.Warnings, reason)
	current := t.out
	t.mu.Unlock()
	t.persist(ctx, current)
}

func (t *Tracker) Output() Output {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.out
}

// persist is a no-op when the body runs outside a job, as in unit tests.
func (t *Tracker) persist(ctx context.Context, current Output) {
	if err := RecordOutput(ctx, current); err != nil {
		log.Printf("[jobs] job %d could not persist progress: %v", t.jobId, err)
	}
}
