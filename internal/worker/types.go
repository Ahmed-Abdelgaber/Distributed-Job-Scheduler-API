package worker

import (
	"github.com/google/uuid"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

type WorkerResult struct {
	JobID    uuid.UUID        `json:"job_id"`
	Status   domain.JobStatus `json:"status"`
	Message  string           `json:"message"`
	WorkerID string           `json:"worker_id"`
}
