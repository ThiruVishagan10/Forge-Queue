package jobs

import (
	"sync"
	"time"
)

type Store struct {
	mu   sync.RWMutex
	jobs map[string]Job
}

func NewStore() *Store {
	return &Store{
		jobs: make(map[string]Job),
	}
}

func (s *Store) Save(job Job) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.jobs[job.ID] = job
}

func (s *Store) Get(id string) (Job, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	job, exists := s.jobs[id]

	return job, exists
}

func (s *Store) UpdateStatus(
	id string,
	status string,
	errormessage string,
) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, exists := s.jobs[id]
	if !exists {
		return false
	}

	now := time.Now().UTC()

	switch status {
	case StatusProcessing:
		if job.Status != StatusQueued {
			return false
		}
		job.StartedAt = &now

	case StatusCompleted, StatusFailed:
		if job.Status != StatusProcessing {
			return false
		}
		job.CompletedAt = &now

	default:
		return false
	}

	job.Status = status
	job.Error = errormessage

	s.jobs[id] = job

	return true
}
