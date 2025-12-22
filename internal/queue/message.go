package queue

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

// JobMessage represents a job sent to the worker via the "jobs" queue
type JobMessage struct {
	JobID         uuid.UUID       `json:"job_id"`
	Type          domain.JobType  `json:"type"`
	Payload       json.RawMessage `json:"payload"`
	RetryCount    int             `json:"retry_count"`
	MaxRetries    int             `json:"max_retries"`
	CorrelationID uuid.UUID       `json:"correlation_id"`
}

// ResultMessage represents the result of a job execution sent to the "results" queue
type ResultMessage struct {
	JobID        uuid.UUID `json:"job_id"`
	Success      bool      `json:"success"`
	ErrorMessage string    `json:"error_message,omitempty"`
	ExecutedAt   time.Time `json:"executed_at"`
	WorkerID     string    `json:"worker_id"`
}

type InProgressMessage struct {
	JobID         uuid.UUID `json:"job_id"`
	CorrelationID uuid.UUID `json:"correlation_id"`
	WorkerID      string    `json:"worker_id"`
}

type HealthCheckMessage struct {
	WorkerID  string    `json:"worker_id"`
	Timestamp time.Time `json:"timestamp"`
	Status    string    `json:"status"` // "ONLINE", "BUSY", etc.
}
