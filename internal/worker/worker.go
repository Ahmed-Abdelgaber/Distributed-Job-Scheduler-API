package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/executor"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/queue"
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

func (w *Worker) Start(ctx context.Context, jobs <-chan queue.ReceivedJob, wg *sync.WaitGroup, results chan<- WorkerResult, healthCheck chan<- domain.HealthCheckRecord, inprogress chan<- queue.InProgressMessage) {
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
			healthCheck <- domain.HealthCheckRecord{
				WorkerID:  w.idStr,
				Timestamp: now,
			}
		case receivedJob, ok := <-jobs:
			if !ok {
				return // Channel closed
			}

			// Convert payload to domain.Job (reconstruct what we need for execution)
			var job domain.Job
			if err := json.Unmarshal(receivedJob.Payload, &job.Payload); err != nil {
				// Fatal payload error - Nack without requeue
				results <- WorkerResult{
					JobID:    receivedJob.JobID,
					Status:   domain.JobStatusFailed,
					Message:  fmt.Sprintf("payload unmarshal error: %v", err),
					WorkerID: w.idStr,
				}
				receivedJob.Nack(false)
				continue
			}
			job.ID = receivedJob.JobID
			job.Type = receivedJob.Type
			job.CorrelationID = receivedJob.CorrelationID
			// Note: We don't have full DB record here, just what was in queue.
			// Executor expects domain.Job.

			inprogress <- queue.InProgressMessage{
				JobID:         job.ID,
				CorrelationID: job.CorrelationID,
				WorkerID:      w.idStr,
			}

			if err := w.executeJob(ctx, job); err != nil {
				results <- WorkerResult{
					JobID:    job.ID,
					Status:   domain.JobStatusFailed,
					Message:  err.Error(),
					WorkerID: w.idStr,
				}
				// Worker always Acks the message because it has been processed (successfully or not).
				// The Result Handler will decide whether to re-queue (retry) based on the failure result.
				receivedJob.Ack()
			} else {
				results <- WorkerResult{
					JobID:    job.ID,
					Status:   domain.JobStatusCompleted,
					Message:  "Job completed successfully",
					WorkerID: w.idStr,
				}
				receivedJob.Ack()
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
