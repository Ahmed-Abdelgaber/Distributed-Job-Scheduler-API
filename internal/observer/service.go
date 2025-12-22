package observer

import (
	"context"
	"fmt"
	"time"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/queue"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/repository"
)

// ObserverService handles the logic for distributed system observations
type ObserverService struct {
	jobRepo         repository.JobRepository
	healthCheckRepo repository.HealthCheckRepository
	publisher       *queue.Publisher
}

// NewObserverService creates a new instance of ObserverService
func NewObserverService(jobRepo repository.JobRepository, healthCheckRepo repository.HealthCheckRepository, publisher *queue.Publisher) *ObserverService {
	return &ObserverService{
		jobRepo:         jobRepo,
		healthCheckRepo: healthCheckRepo,
		publisher:       publisher,
	}
}

// HandleInProgress updates the job status to processing
func (s *ObserverService) HandleInProgress(ctx context.Context, msg queue.InProgressMessage) error {
	// 1. Update status to PROCESSING
	return s.jobRepo.UpdateStatus(ctx, msg.JobID, domain.JobStatusProcessing)
}

// HandleResult updates the job status based on execution result
func (s *ObserverService) HandleResult(ctx context.Context, msg queue.ResultMessage) error {
	if msg.Success {
		// 1. Mark as COMPLETED
		return s.jobRepo.UpdateStatus(ctx, msg.JobID, domain.JobStatusCompleted)
	}

	// 2. Handle Failure with Retry Logic
	job, err := s.jobRepo.GetByID(ctx, msg.JobID)
	if err != nil {
		return err // If we can't find it, we can't retry it logic-wise
	}

	if job.RetryCount < job.MaxRetries {
		// RETRY
		job.RetryCount++
		// Update DB to PENDING (so it's visible as retrying, or we could have a RETRYING status, but PENDING works for now if we just requeue)
		// Better: We might want a 'RETRYING' status or just 'PENDING'.
		// The requirement said "move some features". Re-queueing is key.

		// Publish to Queue first
		err := s.publisher.PublishJob(ctx, queue.JobMessage{
			JobID:         job.ID,
			Type:          job.Type,
			Payload:       job.Payload,
			RetryCount:    job.RetryCount,
			MaxRetries:    job.MaxRetries,
			CorrelationID: job.CorrelationID,
			// Note: We don't have 'ScheduledAt' in JobMessage usually, purely immediate execution for retries?
			// Ideally we use exponential backoff and 'scheduled' queue, but for now immediate retry.
		})
		if err != nil {
			return err
		}

		// Update DB Status
		// We use UpdateStatus for simple status change, but here we also need to update RetryCount.
		// repo.UpdateStatus only updates status.
		// We need to use repo.Update(job) because we changed RetryCount.
		job.Status = domain.JobStatusPending // Put back to PENDING
		errMsg := msg.ErrorMessage
		job.ErrorMessage = &errMsg
		return s.jobRepo.Update(ctx, job)
	}

	// FATAL FAILURE
	// Mark as FAILED
	job.Status = domain.JobStatusFailed
	errMsg := msg.ErrorMessage
	job.ErrorMessage = &errMsg
	return s.jobRepo.Update(ctx, job)
}

func (s *ObserverService) HandleScheduledJobs(ctx context.Context) error {
	jobs, err := s.jobRepo.ListScheduled(ctx)
	if err != nil {
		return err
	}

	fmt.Println("Found", len(jobs), "scheduled jobs")

	for _, job := range jobs {
		if job.ScheduledAt.After(time.Now()) {
			continue
		}
		fmt.Println("Publishing job:", job.ID)
		err := s.publisher.PublishJob(ctx, queue.JobMessage{
			JobID:         job.ID,
			Type:          job.Type,
			Payload:       job.Payload,
			RetryCount:    job.RetryCount,
			MaxRetries:    job.MaxRetries,
			CorrelationID: job.CorrelationID,
		})
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *ObserverService) HandleHealthCheck(ctx context.Context, msg queue.HealthCheckMessage) error {
	return s.healthCheckRepo.UpdateWorkerHealth(ctx, msg.WorkerID, msg.Timestamp, msg.Status)
}
