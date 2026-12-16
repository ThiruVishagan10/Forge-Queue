
package jobs

import (
	"encoding/json"
	"testing"
)

func TestNewJob(t *testing.T) {
	payload := json.RawMessage(`{
		"task": "resize-image"
	}`)

	job, err := NewJob(payload)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if job.ID == "" {
		t.Fatal("expected job ID, got empty string")
	}

	if len(job.ID) != 32 {
		t.Errorf("expected ID length 32, got %d", len(job.ID))
	}

	if job.Status != "queued" {
		t.Errorf("expected status queued, got %s", job.Status)
	}

	if !json.Valid(job.Payload) {
		t.Error("expected valid JSON payload")
	}

	if job.CreatedAt.IsZero() {
		t.Error("expected creation timestamp")
	}

	if job.CreatedAt.Location() != nil &&
		job.CreatedAt.Location().String() != "UTC" {
		t.Errorf("expected UTC timestamp, got %v", job.CreatedAt.Location())
	}
}
