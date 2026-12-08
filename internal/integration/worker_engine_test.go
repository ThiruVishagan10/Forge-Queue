package integration_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	httpapi "github.com/thiruvishagan10/forgequeue/internal/http-api"
	"github.com/thiruvishagan10/forgequeue/internal/jobs"
	"github.com/thiruvishagan10/forgequeue/internal/queue"
	"github.com/thiruvishagan10/forgequeue/internal/worker"
)

const (
	workerCount = 3
	testTimeout = 3 * time.Second
)

type engine struct {
	server *httptest.Server
	queue  *queue.Queue
	pool   *worker.Pool
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

func newEngine(t *testing.T, handler worker.Handler) *engine {
	t.Helper()
	store := jobs.NewStore()
	q := queue.New()
	ctx, cancel := context.WithCancel(context.Background())
	server := httptest.NewServer(httpapi.NewServerWithDependencies(store, q).Handler())
	e := &engine{
		server: server,
		queue:  q,
		pool:   worker.NewPool(q, store, workerCount, handler),
		ctx:    ctx,
		cancel: cancel,
	}
	t.Cleanup(func() {
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			server.Close()
		}()
		waitSignal(t, closed, "HTTP test server to close")
	})
	t.Cleanup(func() {
		e.cancel()
		if e.done != nil {
			waitSignal(t, e.done, "worker pool to stop")
		}
	})
	return e
}

func (e *engine) start(ctx context.Context) {
	e.pool.Start(ctx)
	e.done = make(chan struct{})
	go func() {
		defer close(e.done)
		e.pool.Wait()
	}()
}

func startEngine(t *testing.T) *engine {
	t.Helper()
	e := newEngine(t, worker.Execute)
	e.start(e.ctx)
	return e
}

func waitSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	timer := time.NewTimer(testTimeout)
	defer timer.Stop()
	select {
	case <-signal:
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", description)
	}
}

func (e *engine) request(t *testing.T, method, path, body string, status int, result any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	e.requestWithContext(t, ctx, method, path, body, status, result)
}

func (e *engine) requestWithContext(t *testing.T, ctx context.Context, method, path, body string, status int, result any) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, e.server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := e.server.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s response: %v", method, path, err)
	}
	if resp.StatusCode != status {
		t.Fatalf("%s %s: got HTTP %d, want %d, body %s", method, path, resp.StatusCode, status, data)
	}
	if err := json.Unmarshal(data, result); err != nil {
		t.Fatalf("decode %s %s response: %v (body %s)", method, path, err, data)
	}
}

func (e *engine) submit(t *testing.T, payload string) jobs.Job {
	t.Helper()
	var job jobs.Job
	e.request(t, http.MethodPost, "/jobs", `{"payload":`+payload+`}`, http.StatusAccepted, &job)
	if job.ID == "" {
		t.Fatal("submission returned an empty job ID")
	}
	return job
}

func (e *engine) fetch(t *testing.T, ctx context.Context, id string) jobs.Job {
	t.Helper()
	var job jobs.Job
	e.requestWithContext(t, ctx, http.MethodGet, "/jobs/"+id, "", http.StatusOK, &job)
	if job.ID != id {
		t.Fatalf("GET job %q returned ID %q", id, job.ID)
	}
	return job
}

func (e *engine) retrieve(t *testing.T, id string) jobs.Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	return e.fetch(t, ctx, id)
}

func (e *engine) waitTerminal(t *testing.T, id, status, message string) jobs.Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		job := e.fetch(t, ctx, id)
		switch job.Status {
		case jobs.StatusCompleted, jobs.StatusFailed:
			if job.Status != status || job.Error != message {
				t.Fatalf("job %s ended as %q with error %q, want %q with error %q", id, job.Status, job.Error, status, message)
			}
			return job
		case jobs.StatusQueued, jobs.StatusProcessing:
		default:
			t.Fatalf("job %s returned unknown status %q", id, job.Status)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("job %s did not reach %q, last status %q", id, status, job.Status)
		}
	}
}

func sleepPayload(durationMS int) string {
	return fmt.Sprintf(`{"task":"sleep","duration_ms":%d}`, durationMS)
}

func TestTC01HealthCheck(t *testing.T) {
	e := startEngine(t)
	var result map[string]string
	e.request(t, http.MethodGet, "/health", "", http.StatusOK, &result)
	if result["status"] != "healthy" || result["service"] != "ForgeQueue" {
		t.Fatalf("unexpected health response: %v", result)
	}
}

func TestTC02SuccessfulJobSubmission(t *testing.T) {
	e := newEngine(t, worker.Execute)
	// Keep the job queued until both HTTP responses have been checked.
	payload := sleepPayload(5)
	job := e.submit(t, payload)
	id, err := hex.DecodeString(job.ID)
	if err != nil || len(id) != 16 {
		t.Fatalf("expected a 16-byte hex job ID, got %q", job.ID)
	}
	if job.Status != jobs.StatusQueued || job.CreatedAt.IsZero() || job.StartedAt != nil || job.CompletedAt != nil || job.Error != "" {
		t.Fatalf("unexpected initial job fields: %+v", job)
	}
	var wantPayload, gotPayload map[string]any
	if err := json.Unmarshal([]byte(payload), &wantPayload); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(job.Payload, &gotPayload); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotPayload, wantPayload) {
		t.Fatalf("payload = %v, want %v", gotPayload, wantPayload)
	}
	stored := e.retrieve(t, job.ID)
	if stored.Status != job.Status || !stored.CreatedAt.Equal(job.CreatedAt) || !bytes.Equal(stored.Payload, job.Payload) {
		t.Fatalf("retrieved job differs from submission: %+v", stored)
	}
	e.start(e.ctx)
	e.waitTerminal(t, job.ID, jobs.StatusCompleted, "")
}

func TestTC03JobProcessingStatus(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	e := newEngine(t, func(ctx context.Context, job jobs.Job) error {
		close(entered)
		select {
		case <-release:
			return worker.Execute(ctx, job)
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	e.start(e.ctx)
	job := e.submit(t, sleepPayload(5))
	waitSignal(t, entered, "handler entry")
	processing := e.retrieve(t, job.ID)
	if processing.Status != jobs.StatusProcessing || processing.StartedAt == nil || processing.StartedAt.IsZero() || processing.CompletedAt != nil {
		t.Fatalf("unexpected processing job: %+v", processing)
	}
	close(release)
	e.waitTerminal(t, job.ID, jobs.StatusCompleted, "")
}

func TestTC04SuccessfulJobCompletion(t *testing.T) {
	e := startEngine(t)
	submitted := e.submit(t, sleepPayload(10))
	job := e.waitTerminal(t, submitted.ID, jobs.StatusCompleted, "")
	if job.CreatedAt.IsZero() || !job.CreatedAt.Equal(submitted.CreatedAt) ||
		job.StartedAt == nil || job.StartedAt.IsZero() || job.CompletedAt == nil || job.CompletedAt.IsZero() {
		t.Fatalf("missing or changed lifecycle timestamps: %+v", job)
	}
	if job.StartedAt.Before(job.CreatedAt) || job.CompletedAt.Before(*job.StartedAt) {
		t.Fatalf("out-of-order lifecycle timestamps: created %v, started %v, completed %v", job.CreatedAt, job.StartedAt, job.CompletedAt)
	}
}

func TestTC05IntentionalJobFailure(t *testing.T) {
	e := startEngine(t)
	failed := e.submit(t, `{"task":"fail"}`)
	e.waitTerminal(t, failed.ID, jobs.StatusFailed, "simulated job failure")
	next := e.submit(t, sleepPayload(5))
	e.waitTerminal(t, next.ID, jobs.StatusCompleted, "")
}

func TestTC06UnsupportedTask(t *testing.T) {
	e := startEngine(t)
	job := e.submit(t, `{"task":"resize-image"}`)
	e.waitTerminal(t, job.ID, jobs.StatusFailed, "unsupported task: resize-image")
}

func TestTC07InvalidExecutionDuration(t *testing.T) {
	for _, tc := range []struct {
		name     string
		duration int
	}{
		{"negative", -1000},
		{"above_limit", 30001},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := startEngine(t)
			job := e.submit(t, sleepPayload(tc.duration))
			e.waitTerminal(t, job.ID, jobs.StatusFailed, "invalid duration")
		})
	}
}

func TestTC08InvalidPayloadType(t *testing.T) {
	e := newEngine(t, worker.Execute)
	var result map[string]string
	e.request(t, http.MethodPost, "/jobs", `{"payload":"invalid-payload"}`, http.StatusBadRequest, &result)
	if result["error"] != "Payload must be a valid JSON object" {
		t.Fatalf("unexpected validation error: %v", result)
	}
	// No worker can drain the queue before this assertion.
	if n := e.queue.Len(); n != 0 {
		t.Fatalf("invalid request left %d queued jobs", n)
	}
}

func TestTC09NonexistentJob(t *testing.T) {
	e := startEngine(t)
	var result map[string]string
	e.request(t, http.MethodGet, "/jobs/non-existent-job", "", http.StatusNotFound, &result)
	if result["error"] != "Job not found" {
		t.Fatalf("unexpected missing-job error: %v", result)
	}
}

func TestTC10ConcurrentWorkerExecution(t *testing.T) {
	saturated := make(chan struct{}, 1)
	release := make(chan struct{})
	var mu sync.Mutex
	active, peak := 0, 0
	executions := make(map[string]int)
	e := newEngine(t, func(ctx context.Context, job jobs.Job) error {
		mu.Lock()
		active++
		peak = max(peak, active)
		executions[job.ID]++
		if active == workerCount {
			select {
			case saturated <- struct{}{}:
			default:
			}
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			active--
			mu.Unlock()
		}()
		select {
		case <-release:
			return worker.Execute(ctx, job)
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	e.start(e.ctx)

	ids := make([]string, 0, 5)
	seen := make(map[string]bool)
	for i := 0; i < 5; i++ {
		job := e.submit(t, sleepPayload(5+i))
		if seen[job.ID] {
			t.Fatalf("duplicate job ID %q", job.ID)
		}
		seen[job.ID] = true
		ids = append(ids, job.ID)
		if len(ids) == workerCount {
			waitSignal(t, saturated, "three concurrent executions")
		}
	}
	for i, id := range ids {
		want := jobs.StatusQueued
		if i < workerCount {
			want = jobs.StatusProcessing
		}
		if job := e.retrieve(t, id); job.Status != want {
			t.Fatalf("job %s while workers are occupied: got %q, want %q", id, job.Status, want)
		}
	}
	if n := e.queue.Len(); n != 2 {
		t.Fatalf("queued jobs while workers are occupied = %d, want 2", n)
	}

	close(release)
	for _, id := range ids {
		e.waitTerminal(t, id, jobs.StatusCompleted, "")
	}
	e.cancel()
	waitSignal(t, e.done, "workers to finish")
	if peak != workerCount || active != 0 {
		t.Fatalf("execution counts: peak %d, active %d, want peak %d and no active jobs", peak, active, workerCount)
	}
	if len(executions) != len(ids) {
		t.Fatalf("executed %d distinct jobs, want %d", len(executions), len(ids))
	}
	for _, id := range ids {
		if n := executions[id]; n != 1 {
			t.Errorf("job %s executed %d times, want 1", id, n)
		}
	}
}

func TestTC11WorkerRecoveryAfterJobFailure(t *testing.T) {
	var first, second jobs.Job
	blockers := make(chan struct{}, workerCount-1)
	release := make(chan struct{})
	e := newEngine(t, func(ctx context.Context, job jobs.Job) error {
		if job.ID == first.ID || job.ID == second.ID {
			select {
			case blockers <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return worker.Execute(ctx, job)
	})
	// Keep two workers busy so the same worker must survive both failures.
	first = e.submit(t, sleepPayload(0))
	second = e.submit(t, sleepPayload(0))
	e.start(e.ctx)
	waitSignal(t, blockers, "first blocker to start")
	waitSignal(t, blockers, "second blocker to start")

	for _, step := range []struct {
		payload string
		status  string
		message string
	}{
		{`{"task":"fail"}`, jobs.StatusFailed, "simulated job failure"},
		{sleepPayload(5), jobs.StatusCompleted, ""},
		{`{"task":"fail"}`, jobs.StatusFailed, "simulated job failure"},
		{sleepPayload(5), jobs.StatusCompleted, ""},
	} {
		job := e.submit(t, step.payload)
		e.waitTerminal(t, job.ID, step.status, step.message)
	}
	close(release)
	e.waitTerminal(t, first.ID, jobs.StatusCompleted, "")
	e.waitTerminal(t, second.ID, jobs.StatusCompleted, "")
}

// observedContext reports when a caller evaluates its cancellation select.
type observedContext struct {
	context.Context
	observed chan<- struct{}
}

func (c observedContext) Done() <-chan struct{} {
	select {
	case c.observed <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestTC12ShutdownWithIdleWorkers(t *testing.T) {
	e := newEngine(t, worker.Execute)
	waiting := make(chan struct{}, workerCount)
	e.start(observedContext{Context: e.ctx, observed: waiting})
	// An empty queue sends no notifications before cancellation.
	for i := 0; i < workerCount; i++ {
		waitSignal(t, waiting, "an idle worker to reach the cancellation select")
	}
	e.cancel()
	waitSignal(t, e.done, "all idle workers to stop")
}

func TestTC13ShutdownDuringActiveExecution(t *testing.T) {
	executing := make(chan struct{}, 1)
	e := newEngine(t, func(ctx context.Context, job jobs.Job) error {
		return worker.Execute(observedContext{Context: ctx, observed: executing}, job)
	})
	e.start(e.ctx)
	job := e.submit(t, sleepPayload(30_000))
	waitSignal(t, executing, "the real sleep executor to enter its cancellation select")
	if processing := e.retrieve(t, job.ID); processing.Status != jobs.StatusProcessing || processing.StartedAt == nil {
		t.Fatalf("expected to cancel a processing job, got %+v", processing)
	}
	e.cancel()
	waitSignal(t, e.done, "all workers to stop after cancellation")
	failed := e.waitTerminal(t, job.ID, jobs.StatusFailed, context.Canceled.Error())
	if failed.CompletedAt == nil || failed.CompletedAt.IsZero() {
		t.Fatal("canceled job is missing completed_at")
	}
}
