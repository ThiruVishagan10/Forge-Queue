package jobs

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

type Job struct {
	ID        string          `json:"id"`
	Payload   json.RawMessage `json:"payload"`
	Status    string          `json:"status"`
	CreatedAt time.Time       `json:"created_at"`
}

func NewJob(payload json.RawMessage) (Job, error) {
	randomBytes := make([]byte, 16)
	if _, err := rand.Read(randomBytes); err != nil {
		return Job{}, err
	}

	return Job{
		ID:        hex.EncodeToString(randomBytes),
		Payload:   payload,
		Status:    "queued",
		CreatedAt: time.Now().UTC(),
	}, nil
}
