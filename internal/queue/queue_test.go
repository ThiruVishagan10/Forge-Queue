
package queue

import (
	"fmt"
	"sync"
	"testing"

	"github.com/thiruvishagan10/forgequeue/internal/jobs"
)

func TestQueueFIFO(t *testing.T) {
	q := New()

	jobA := jobs.Job{ID: "A"}
	jobB := jobs.Job{ID: "B"}
	jobC := jobs.Job{ID: "C"}

	q.Enqueue(jobA)
	q.Enqueue(jobB)
	q.Enqueue(jobC)

	first, ok := q.Dequeue()
	if !ok || first.ID != "A" {
		t.Fatalf("expected A, got %v", first.ID)
	}

	second, ok := q.Dequeue()
	if !ok || second.ID != "B" {
		t.Fatalf("expected B, got %v", second.ID)
	}

	third, ok := q.Dequeue()
	if !ok || third.ID != "C" {
		t.Fatalf("expected C, got %v", third.ID)
	}
}

func TestQueueEmpty(t *testing.T) {
	q := New()

	_, ok := q.Dequeue()

	if ok {
		t.Fatal("expected empty queue")
	}
}

func TestQueueLength(t *testing.T) {
	q := New()

	q.Enqueue(jobs.Job{ID: "A"})
	q.Enqueue(jobs.Job{ID: "B"})

	if q.Len() != 2 {
		t.Fatalf("expected length 2, got %d", q.Len())
	}

	q.Dequeue()

	if q.Len() != 1 {
		t.Fatalf("expected length 1, got %d", q.Len())
	}
}

func TestQueueConcurrentAccess(t *testing.T) {
	q := New()

	const count = 100

	var wg sync.WaitGroup

	for i := 0; i < count; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			q.Enqueue(jobs.Job{
				ID: fmt.Sprintf("job-%d", id),
			})
		}(i)
	}

	wg.Wait()

	if q.Len() != count {
		t.Fatalf("expected %d jobs, got %d", count, q.Len())
	}

	seen := make(map[string]bool)

	for i := 0; i < count; i++ {
		job, ok := q.Dequeue()

		if !ok {
			t.Fatal("unexpected empty queue")
		}

		if seen[job.ID] {
			t.Fatalf("duplicate job: %s", job.ID)
		}

		seen[job.ID] = true
	}

	if q.Len() != 0 {
		t.Fatalf("expected empty queue, got %d", q.Len())
	}
}

func TestQueueCompaction(t *testing.T) {
	q := New()

	for i := 0; i < 200; i++ {
		q.Enqueue(jobs.Job{
			ID: fmt.Sprintf("job-%d", i),
		})
	}

	for i := 0; i < 150; i++ {
		job, ok := q.Dequeue()

		if !ok {
			t.Fatal("unexpected empty queue")
		}

		if job.ID != fmt.Sprintf("job-%d", i) {
			t.Fatalf("unexpected job order: %s", job.ID)
		}
	}

	if q.Len() != 50 {
		t.Fatalf("expected 50 pending jobs, got %d", q.Len())
	}

	job, ok := q.Dequeue()

	if !ok || job.ID != "job-150" {
		t.Fatalf("expected job-150, got %s", job.ID)
	}
}
