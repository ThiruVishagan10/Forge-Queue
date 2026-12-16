package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/thiruvishagan10/forgequeue/internal/jobs"
)

func Execute(
	ctx context.Context,
	job jobs.Job,
) error {
	var payload struct {
		Task       string `json:"task"`
		DurationMS int    `json:"duration_ms"`
	}

	if err := json.Unmarshal(
		job.Payload,
		&payload,
	); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}

	switch payload.Task {
	case "sleep":
		if payload.DurationMS < 0 ||
			payload.DurationMS > 30000 {
			return errors.New("invalid duration")
		}

		timer := time.NewTimer(
			time.Duration(payload.DurationMS) *
				time.Millisecond,
		)
		defer timer.Stop()

		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-timer.C:
			return nil
		}

	case "fail":
		return errors.New("simulated job failure")

	default:
		return fmt.Errorf(
			"unsupported task: %s",
			payload.Task,
		)
	}
}
