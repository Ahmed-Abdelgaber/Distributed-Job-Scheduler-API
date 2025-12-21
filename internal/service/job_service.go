package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/queue"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/repository"
)

// Job service - business logic layer

type JobService interface {
	ListJobs(ctx context.Context, opts domain.ListJobsOptions) ([]domain.Job, int, error)
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	CreateJob(ctx context.Context, job domain.Job) (*domain.Job, error)
	UpdateJobStatus(ctx context.Context, id string, status domain.JobStatus) (*domain.Job, error)
	DeleteJob(ctx context.Context, id string) error
}

type jobService struct {
	repo      repository.JobRepository
	publisher *queue.Publisher
}

func NewJobService(repo repository.JobRepository, publisher *queue.Publisher) JobService {
	return &jobService{
		repo:      repo,
		publisher: publisher,
	}
}

func (s *jobService) ListJobs(ctx context.Context, opts domain.ListJobsOptions) ([]domain.Job, int, error) {
	// Business logic could go here:
	// - Validate options
	// - Apply default limits
	// - Check user permissions
	// - Add caching

	// Apply sensible defaults
	if opts.Limit <= 0 {
		opts.Limit = 10
	}
	if opts.Limit > 100 {
		opts.Limit = 100 // Max limit to prevent abuse
	}

	return s.repo.List(ctx, opts)
}

func (s *jobService) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	jobID, err := uuid.Parse(id)
	if err != nil {
		return nil, ErrInvalidJobID
	}

	job, err := s.repo.GetByID(ctx, jobID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, ErrJobNotFound
		}
		return nil, err
	}

	return job, nil
}

func (s *jobService) CreateJob(ctx context.Context, job domain.Job) (*domain.Job, error) {
	// Business logic: set defaults and generate IDs
	now := time.Now()
	job.ID = uuid.New()
	job.Status = domain.JobStatusPending
	job.CreatedAt = &now
	job.UpdatedAt = &now
	job.CorrelationID = uuid.New()
	job.RetryCount = 0

	if job.MaxRetries == 0 {
		job.MaxRetries = 3 // Default max retries
	}

	if err := s.repo.Create(ctx, &job); err != nil {
		return nil, err
	}

	// If the job is scheduled for immediate execution (ScheduledAt is nil), publish it to the queue
	if job.ScheduledAt == nil {
		msg := queue.JobMessage{
			JobID:         job.ID,
			Type:          job.Type,
			Payload:       job.Payload,
			RetryCount:    job.RetryCount,
			MaxRetries:    job.MaxRetries,
			CorrelationID: job.CorrelationID,
		}

		if err := s.publisher.PublishJob(ctx, msg); err != nil {
			// Note: The job is saved in DB but failed to publish.
			// A reliable system would have a recovery mechanism (like the scheduler picking up stuck pending jobs).
			return nil, fmt.Errorf("job created but failed to publish: %w", err)
		}
	}

	return &job, nil
}

func (s *jobService) UpdateJobStatus(ctx context.Context, id string, status domain.JobStatus) (*domain.Job, error) {
	jobID, err := uuid.Parse(id)
	if err != nil {
		return nil, ErrInvalidJobID
	}

	// Get existing job
	job, err := s.repo.GetByID(ctx, jobID)
	if err != nil {
		return nil, ErrJobNotFound
	}

	// Business logic: validate status transitions
	// (could add state machine logic here)
	now := time.Now()
	job.Status = status
	job.UpdatedAt = &now

	// Set timestamps based on status
	if status == domain.JobStatusProcessing && job.StartedAt == nil {
		job.StartedAt = &now
	}
	if status == domain.JobStatusCompleted || status == domain.JobStatusFailed {
		job.CompletedAt = &now
	}

	if err := s.repo.Update(ctx, job); err != nil {
		return nil, err
	}

	return job, nil
}

func (s *jobService) DeleteJob(ctx context.Context, id string) error {
	jobID, err := uuid.Parse(id)
	if err != nil {
		return ErrInvalidJobID
	}

	return s.repo.Delete(ctx, jobID)
}
