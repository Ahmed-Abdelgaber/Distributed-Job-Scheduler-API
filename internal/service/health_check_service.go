package service

import (
	"context"
	"time"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/config"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/repository"
)

type HealthCheckService interface {
	GetHealthCheck(ctx context.Context) (domain.ClusterHealthCheck, error)
}

type healthCheckService struct {
	healthCheckRepo repository.HealthCheckRepository
}

func NewHealthCheckService(healthCheckRepo repository.HealthCheckRepository) HealthCheckService {
	return &healthCheckService{healthCheckRepo: healthCheckRepo}
}

func (s *healthCheckService) GetHealthCheck(ctx context.Context) (domain.ClusterHealthCheck, error) {
	cfg := config.LoadWorkerConfig()
	// Get all workers health
	workers, err := s.healthCheckRepo.GetWorkersHealth(ctx)
	if err != nil {
		return domain.ClusterHealthCheck{}, err
	}

	totalWorkers := len(workers)
	stuckWorkers := 0
	for _, worker := range workers {
		if time.Since(worker.Timestamp).Seconds() > cfg.StuckThreshold.Seconds() {
			stuckWorkers++
		}
	}

	var clusterStatus string
	if stuckWorkers > 0 {
		clusterStatus = "Unhealthy"
	} else {
		clusterStatus = "Healthy"
	}

	return domain.ClusterHealthCheck{
		RunnigWorkers:  totalWorkers - stuckWorkers,
		TotalWorkers:   cfg.WorkerCount,
		StuckWorkers:   stuckWorkers,
		ClusterStatus:  clusterStatus,
		ClusterWorkers: workers,
	}, nil
}
