package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Job domain model and related types

type JobStatus string

const (
	JobStatusPending    JobStatus = "pending"
	JobStatusScheduled  JobStatus = "scheduled"
	JobStatusProcessing JobStatus = "processing"
	JobStatusCompleted  JobStatus = "completed"
	JobStatusFailed     JobStatus = "failed"
	JobStatusCancelled  JobStatus = "cancelled"
)

type JobType string

const (
	JobTypeWebhook JobType = "webhook"
	JobTypeEmail   JobType = "email"
)

type Job struct {
	ID            uuid.UUID       `json:"id"`
	Type          JobType         `json:"type"`
	Status        JobStatus       `json:"status"`
	Payload       json.RawMessage `json:"payload"`
	ScheduledAt   *time.Time      `json:"scheduled_at"`
	CreatedAt     *time.Time      `json:"created_at"`
	UpdatedAt     *time.Time      `json:"updated_at"`
	DeletedAt     *time.Time      `json:"deleted_at,omitempty"`
	StartedAt     *time.Time      `json:"started_at,omitempty"`
	CompletedAt   *time.Time      `json:"completed_at,omitempty"` // Matches DB column
	RetryCount    int             `json:"retry_count"`
	MaxRetries    int             `json:"max_retries"`
	ErrorMessage  *string         `json:"error_message,omitempty"` // Pointer to handle NULL
	CorrelationID uuid.UUID       `json:"correlation_id"`
}
