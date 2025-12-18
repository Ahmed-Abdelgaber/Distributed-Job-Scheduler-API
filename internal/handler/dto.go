package handler

import (
	"encoding/json"
	"time"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

// Request/Response DTOs for API
// TODO: Implement in Phase 2

// ListJobsRequest represents query parameters for listing jobs
type ListJobsRequest struct {
	// form tag = query parameter name, binding = validation rules
	Status string `form:"status"`           // Filter by status (optional)
	Type   string `form:"type"`             // Filter by type (optional)
	Limit  int    `form:"limit,default=10"` // Pagination: items per page
	Offset int    `form:"offset,default=0"` // Pagination: skip N items
}

type ListJobsResponse struct {
	Jobs    []domain.Job `json:"jobs"`
	Total   int          `json:"total"`    // Total matching jobs
	Limit   int          `json:"limit"`    // Current page size
	Offset  int          `json:"offset"`   // Current offset
	HasMore bool         `json:"has_more"` // Are there more pages?
}

type GetJobRequest struct {
	ID string `uri:"id" binding:"required"`
}

type GetJobResponse struct {
	Job domain.Job `json:"job"`
}

type CreateJobRequest struct {
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	ScheduledAt string          `json:"scheduled_at"`
	MaxRetries  int             `json:"max_retries"`
	// CorrelationID uuid.UUID       `json:"correlation_id"`
}

func (r CreateJobRequest) ToDomain() domain.Job {
	job := domain.Job{
		Type:       domain.JobType(r.Type),
		Payload:    r.Payload,
		MaxRetries: r.MaxRetries,
	}
	// Parse ScheduledAt if provided
	if r.ScheduledAt != "" {
		t, err := time.Parse(time.RFC3339, r.ScheduledAt)
		if err == nil {
			job.ScheduledAt = &t
		}
	}
	return job
}

type CreateJobResponse struct {
	Job domain.Job `json:"job"`
}

type UpdateJobRequest struct {
	ID     string `uri:"id" binding:"required"`
	Status string `json:"status"`
}

type UpdateJobResponse struct {
	Job domain.Job `json:"job"`
}

type DeleteJobRequest struct {
	ID string `uri:"id" binding:"required"`
}
