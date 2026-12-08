package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/thiruvishagan10/forgequeue/internal/jobs"
	"github.com/thiruvishagan10/forgequeue/internal/queue"
)

func TestWorkerPool(t *testing.T) {
	tests := []struct {
		name       string
		handlerErr error
		wantStatus string
	}{
		{
			name:       "successful job",
			wantStatus: jobs.StatusCompleted,
		},
		{
			name:       "failed job",
			handlerErr: errors.New("test failure"),
			wantStatus: jobs.StatusFailed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := jobs.NewStore()
			q := queue.New()

			job, err := jobs.NewJob(
				json.RawMessage(`{"task":"test"}`),
			)
			if err != nil {
				t.Fatal(err)
			}

			store.Save(job)
			q.Enqueue(job)

			ctx, cancel := context.WithCancel(
				context.Background(),
			)

			pool := NewPool(
				q,
				store,
				2,
				func(ctx context.Context, job jobs.Job) error {
					return tt.handlerErr
				},
			)

			pool.Start(ctx)

			defer func() {
				cancel()
				pool.Wait()
			}()

			deadline := time.NewTimer(2 * time.Second)
			defer deadline.Stop()

			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()

			for {
				select {
				case <-deadline.C:
					t.Fatal("job did not finish")

				case <-ticker.C:
					result, ok := store.Get(job.ID)

					if !ok {
						t.Fatal("job not found")
					}

					if result.Status == jobs.StatusCompleted ||
						result.Status == jobs.StatusFailed {

						if result.Status != tt.wantStatus {
							t.Fatalf(
								"expected %s, got %s",
								tt.wantStatus,
								result.Status,
							)
						}

						if result.StartedAt == nil ||
							result.CompletedAt == nil {
							t.Fatal("missing lifecycle timestamps")
						}

						if tt.handlerErr != nil &&
							result.Error != tt.handlerErr.Error() {
							t.Fatal("unexpected error message")
						}

						return
					}
				}
			}
		})
	}
}
