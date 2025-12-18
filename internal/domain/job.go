package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Job domain model and related types
// TODO: Implement in Phase 2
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
	ID            uuid.UUID
	Type          JobType
	Status        JobStatus
	Payload       json.RawMessage
	ScheduledAt   *time.Time
	CreatedAt     *time.Time
	UpdatedAt     *time.Time
	DeletedAt     *time.Time
	StartedAt     *time.Time
	FinishedAt    *time.Time
	RetryCount    int
	MaxRetries    int
	Error         string
	CorrelationID uuid.UUID
}
