package worker

import "time"

type WorkerResult struct {
	JobID    string `json:"job_id"`
	Status   string `json:"status"`
	Message  string `json:"message"`
	WorkerID string `json:"worker_id"`
}

type HealthCheck struct {
	WorkerID  string    `json:"worker_id"`
	Timestamp time.Time `json:"timestamp"`
}
