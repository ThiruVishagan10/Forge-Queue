
package jobs

import (
	"encoding/json"
	"testing"
)

func TestStoreSaveAndGet(t *testing.T) {
	store := NewStore()

	payload := json.RawMessage(`{"task":"test"}`)

	job, err := NewJob(payload)
	if err != nil {
		t.Fatal(err)
	}

	store.Save(job)

	retrieved, exists := store.Get(job.ID)

	if !exists {
		t.Fatal("expected job to exist")
	}

	if retrieved.ID != job.ID {
		t.Errorf(
			"expected ID %s, got %s",
			job.ID,
			retrieved.ID,
		)
	}
}

func TestStoreGetMissingJob(t *testing.T) {
	store := NewStore()

	_, exists := store.Get("non-existent-id")

	if exists {
		t.Error("expected job not to exist")
	}
}


func TestStoreConcurrentAccess(t *testing.T) {
	store := NewStore()

	const workers = 100

	done := make(chan bool, workers)

	for i := 0; i < workers; i++ {
		go func() {
			job, err := NewJob(
				json.RawMessage(`{"task":"concurrent-test"}`),
			)

			if err != nil {
				t.Error(err)
				done <- false
				return
			}

			store.Save(job)
			_, exists := store.Get(job.ID)

			done <- exists
		}()
	}

	for i := 0; i < workers; i++ {
		if !<-done {
			t.Error("concurrent job operation failed")
		}
	}
}
