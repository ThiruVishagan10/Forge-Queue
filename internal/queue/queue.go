package queue

import (
	"sync"

	"github.com/thiruvishagan10/forgequeue/internal/jobs"
)

type Queue struct {
	mu    sync.Mutex
	items []jobs.Job
	head  int
}

func New() *Queue {
	return &Queue{
		items: make([]jobs.Job, 0),
	}
}

// Queuing the Jobs
func (q *Queue) Enqueue(job jobs.Job) {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.items = append(q.items, job)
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
		q.items = append([]jobs.Job(nil), q.items[q.head:]...)
		q.head = 0
	}

	return job, true
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return len(q.items) - q.head
}
