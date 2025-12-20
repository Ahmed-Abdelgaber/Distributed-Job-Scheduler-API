package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/executor"
)

var ErrWorkerPanic = errors.New("worker panic")

type Worker struct {
	id                  int
	idStr               string // Pre-formatted ID string to avoid repeated Sprintf
	jobExecutor         executor.JobExecutor
	healthCheckInterval time.Duration
}

func NewWorker(id int, jobExecutor executor.JobExecutor, healthCheckInterval time.Duration) *Worker {
	return &Worker{
		id:                  id,
		idStr:               fmt.Sprintf("%d", id),
		jobExecutor:         jobExecutor,
		healthCheckInterval: healthCheckInterval,
	}
}

func (w *Worker) Start(ctx context.Context, jobs <-chan domain.Job, wg *sync.WaitGroup, results chan<- WorkerResult, healthCheck chan<- HealthCheck) {
	defer wg.Done()
	ticker := time.NewTicker(w.healthCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			fmt.Printf("Worker %s shutting down\n", w.idStr)
			return
		case <-ticker.C:
			now := time.Now()
			healthCheck <- HealthCheck{
				WorkerID:  w.idStr,
				Timestamp: now,
			}
		case job, ok := <-jobs:
			if !ok {
				return // Channel closed
			}

			if err := w.executeJob(ctx, job); err != nil {
				results <- WorkerResult{
					JobID:    job.ID.String(),
					Status:   string(domain.JobStatusFailed),
					Message:  err.Error(),
					WorkerID: w.idStr,
				}
			} else {
				results <- WorkerResult{
					JobID:    job.ID.String(),
					Status:   string(domain.JobStatusCompleted),
					Message:  "Job completed successfully",
					WorkerID: w.idStr,
				}
			}
		}
	}
}

func (w *Worker) executeJob(ctx context.Context, job domain.Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = ErrWorkerPanic
		}
	}()
	return w.jobExecutor.Execute(ctx, job)
}
