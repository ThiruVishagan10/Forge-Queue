package worker

import (
	"context"
	"log"
	"sync"

	"github.com/thiruvishagan10/forgequeue/internal/jobs"
	"github.com/thiruvishagan10/forgequeue/internal/queue"
)

type Handler func(context.Context, jobs.Job) error

type Pool struct {
	queue   *queue.Queue
	store   *jobs.Store
	handler Handler
	size    int
	wg      sync.WaitGroup
}

func NewPool(
	q *queue.Queue,
	store *jobs.Store,
	size int,
	handler Handler,
) *Pool {
	return &Pool{
		queue:   q,
		store:   store,
		size:    size,
		handler: handler,
	}
}

func (p *Pool) Start(ctx context.Context) {
	for i := 1; i <= p.size; i++ {
		p.wg.Add(1)

		go p.run(ctx, i)
	}
}

func (p *Pool) run(
	ctx context.Context,
	workerID int,
) {
	defer p.wg.Done()

	log.Printf("Worker %d started", workerID)

	for {
		job, err := p.queue.WaitDequeue(ctx)

		if err != nil {
			log.Printf("Worker %d Stopped", workerID)
			return
		}

		p.process(ctx, workerID, job)
	}
}

func (p *Pool) process(
	ctx context.Context,
	workerID int,
	job jobs.Job,
) {
	if !p.store.UpdateStatus(
		job.ID,
		jobs.StatusProcessing,
		"",
	) {
		return
	}

	log.Printf(
		"Worker %d processing job %s",
		workerID,
		job.ID,
	)

	err := p.handler(ctx, job)

	if err != nil {
		p.store.UpdateStatus(
			job.ID,
			jobs.StatusFailed,
			err.Error(),
		)

		log.Printf("Job %s failed: %v", job.ID, err)
		return
	}

	p.store.UpdateStatus(
		job.ID,
		jobs.StatusCompleted,
		"",
	)

	log.Printf("Job %s completed", job.ID)
}

func (p *Pool) Wait() {
	p.wg.Wait()
}
