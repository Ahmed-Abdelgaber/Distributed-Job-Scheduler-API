package worker

import (
	"time"

	"github.com/google/uuid"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

type WorkerResult struct {
	JobID    uuid.UUID        `json:"job_id"`
	Status   domain.JobStatus `json:"status"`
	Message  string           `json:"message"`
	WorkerID string           `json:"worker_id"`
}

type HealthCheck struct {
	WorkerID  string    `json:"worker_id"`
	Timestamp time.Time `json:"timestamp"`
}
