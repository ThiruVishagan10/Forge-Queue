package queue

import (
	"context"
	"sync"

	"github.com/thiruvishagan10/forgequeue/internal/jobs"
)

type Queue struct {
	mu     sync.Mutex
	items  []jobs.Job
	head   int
	notify chan struct{}
}

func New() *Queue {
	return &Queue{
		items:  make([]jobs.Job, 0),
		notify: make(chan struct{}, 1),
	}
}

func (q *Queue) signal() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

// Queuing the Jobs
func (q *Queue) Enqueue(job jobs.Job) {
	q.mu.Lock()
	q.items = append(q.items, job)
	q.mu.Unlock()

	q.signal()
}

// Dequeuing the Jobs and returning the oldest job
func (q *Queue) Dequeue() (jobs.Job, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.head >= len(q.items) {
		return jobs.Job{}, false
	}

	job := q.items[q.head]

	q.items[q.head] = jobs.Job{}

	q.head++

	if q.head >= 64 && q.head*2 >= len(q.items) {
		q.items = append(
			[]jobs.Job(nil),
			q.items[q.head:]...,
		)
		q.head = 0
	}

	if q.head < len(q.items) {
		q.signal()
	}

	return job, true
}

func (q *Queue) WaitDequeue(ctx context.Context) (jobs.Job, error) {
	for {
		if err := ctx.Err(); err != nil {
			return jobs.Job{}, err
		}

		if job, ok := q.Dequeue(); ok {
			return job, nil
		}

		select {
		case <-ctx.Done():
			return jobs.Job{}, ctx.Err()

		case <-q.notify:
		}
	}
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return len(q.items) - q.head
}
