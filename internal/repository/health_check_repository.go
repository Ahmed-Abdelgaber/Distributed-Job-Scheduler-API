package repository

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

type HealthCheckRepository interface {
	UpdateWorkerHealth(ctx context.Context, workerID string, lastHeartbeat time.Time, status string) error
	GetWorkersHealth(ctx context.Context) ([]domain.HealthCheckRecord, error)
}

type healthCheckRepository struct {
	pool *pgxpool.Pool
}

func NewHealthCheckRepository(pool *pgxpool.Pool) HealthCheckRepository {
	return &healthCheckRepository{pool: pool}
}

func (r *healthCheckRepository) UpdateWorkerHealth(ctx context.Context, workerID string, lastHeartbeat time.Time, status string) error {
	query := `INSERT INTO worker_health (worker_id, last_heartbeat_at, status) VALUES ($1, $2, $3) ON CONFLICT (worker_id) DO UPDATE SET last_heartbeat_at = $2, status = $3`
	_, err := r.pool.Exec(ctx, query, workerID, lastHeartbeat, status)
	return err
}

func (r *healthCheckRepository) GetWorkersHealth(ctx context.Context) ([]domain.HealthCheckRecord, error) {
	query := `SELECT worker_id, last_heartbeat_at, status FROM worker_health`
	rows, err := r.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	workers := []domain.HealthCheckRecord{}
	for rows.Next() {
		var worker domain.HealthCheckRecord
		err := rows.Scan(&worker.WorkerID, &worker.Timestamp, &worker.Status)
		if err != nil {
			return nil, err
		}
		workers = append(workers, worker)
	}
	return workers, nil
}
