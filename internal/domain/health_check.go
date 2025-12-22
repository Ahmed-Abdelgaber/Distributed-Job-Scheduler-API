package domain

import (
	"time"
)

type HealthCheckRecord struct {
	WorkerID  string    `json:"worker_id"`
	Timestamp time.Time `json:"timestamp"`
	Status    string    `json:"status"`
}

type ClusterHealthCheck struct {
	RunnigWorkers  int                 `json:"running_workers"`
	TotalWorkers   int                 `json:"total_workers"`
	StuckWorkers   int                 `json:"stuck_workers"`
	ClusterStatus  string              `json:"cluster_status"`
	ClusterWorkers []HealthCheckRecord `json:"cluster_workers"`
}
