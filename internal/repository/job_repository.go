package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

// ... (omitted)

// Job repository - database access layer for jobs

type JobRepository interface {
	List(ctx context.Context, opts domain.ListJobsOptions) ([]domain.Job, int, error)
	GetByID(ctx context.Context, jobID uuid.UUID) (*domain.Job, error)
	ListScheduled(ctx context.Context) ([]domain.Job, error)
	Create(ctx context.Context, job *domain.Job) error
	Update(ctx context.Context, job *domain.Job) error
	Delete(ctx context.Context, jobID uuid.UUID) error
	UpdateStatus(ctx context.Context, jobID uuid.UUID, status domain.JobStatus) error
}

type jobRepository struct {
	pool *pgxpool.Pool
}

func NewJobRepository(pool *pgxpool.Pool) JobRepository {
	return &jobRepository{pool: pool}
}

func (r *jobRepository) List(ctx context.Context, opts domain.ListJobsOptions) ([]domain.Job, int, error) {
	// Build query dynamically with proper parameter numbering
	baseQuery := buildListQuery()

	countQuery := `SELECT COUNT(*) FROM jobs WHERE deleted_at IS NULL`

	var args []interface{}
	argNum := 1

	// Add status filter
	if opts.Status != "" {
		filter := fmt.Sprintf(" AND status = $%d", argNum)
		baseQuery += filter
		countQuery += filter
		args = append(args, opts.Status)
		argNum++
	}

	// Add type filter
	if opts.Type != "" {
		filter := fmt.Sprintf(" AND type = $%d", argNum)
		baseQuery += filter
		countQuery += filter
		args = append(args, opts.Type)
		argNum++
	}

	// Get total count first (using same filters, no pagination)
	var total int
	countArgs := make([]interface{}, len(args))
	copy(countArgs, args)
	err := r.pool.QueryRow(ctx, countQuery, countArgs...).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("count query failed: %w", err)
	}

	// Add ordering and pagination to main query
	baseQuery += " ORDER BY created_at DESC"
	baseQuery += fmt.Sprintf(" LIMIT $%d OFFSET $%d", argNum, argNum+1)
	args = append(args, opts.Limit, opts.Offset)

	// Execute main query
	rows, err := r.pool.Query(ctx, baseQuery, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list query failed: %w", err)
	}
	defer rows.Close()

	jobs, err := buildListResponse(rows)
	if err != nil {
		return nil, 0, fmt.Errorf("build list response failed: %w", err)
	}

	return jobs, total, nil
}

func (r *jobRepository) GetByID(ctx context.Context, jobID uuid.UUID) (*domain.Job, error) {
	query := `SELECT id, type, status, payload, scheduled_at, started_at, 
		completed_at, deleted_at, retry_count, max_retries, error_message, 
		correlation_id, created_at, updated_at 
		FROM jobs WHERE id = $1 AND deleted_at IS NULL`

	var job domain.Job
	err := r.pool.QueryRow(ctx, query, jobID).Scan(
		&job.ID,
		&job.Type,
		&job.Status,
		&job.Payload,
		&job.ScheduledAt,
		&job.StartedAt,
		&job.CompletedAt,
		&job.DeletedAt,
		&job.RetryCount,
		&job.MaxRetries,
		&job.ErrorMessage,
		&job.CorrelationID,
		&job.CreatedAt,
		&job.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("%w: %v", ErrDatabase, err)
	}
	return &job, nil
}

func (r *jobRepository) ListScheduled(ctx context.Context) ([]domain.Job, error) {
	query := buildListQuery()
	query += " AND status = $1"
	args := []interface{}{domain.JobStatusScheduled}

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list scheduled query failed: %w", err)
	}
	defer rows.Close()

	jobs, err := buildListResponse(rows)
	if err != nil {
		return nil, fmt.Errorf("build list response failed: %w", err)
	}
	return jobs, nil
}

func (r *jobRepository) Create(ctx context.Context, job *domain.Job) error {
	query := `INSERT INTO jobs (id, type, status, payload, scheduled_at, 
		retry_count, max_retries, correlation_id, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`

	_, err := r.pool.Exec(ctx, query,
		job.ID,
		job.Type,
		job.Status,
		job.Payload,
		job.ScheduledAt,
		job.RetryCount,
		job.MaxRetries,
		job.CorrelationID,
		job.CreatedAt,
		job.UpdatedAt,
	)
	return err
}

func (r *jobRepository) Update(ctx context.Context, job *domain.Job) error {
	query := `UPDATE jobs SET status = $2, error_message = $3, 
		started_at = $4, completed_at = $5, retry_count = $6, updated_at = $7
		WHERE id = $1`

	_, err := r.pool.Exec(ctx, query,
		job.ID,
		job.Status,
		job.ErrorMessage,
		job.StartedAt,
		job.CompletedAt,
		job.RetryCount,
		job.UpdatedAt,
	)
	return err
}

func (r *jobRepository) Delete(ctx context.Context, jobID uuid.UUID) error {
	// Soft delete
	query := `UPDATE jobs SET deleted_at = NOW(), updated_at = NOW() WHERE id = $1`
	_, err := r.pool.Exec(ctx, query, jobID)
	return err
}

func (r *jobRepository) UpdateStatus(ctx context.Context, jobID uuid.UUID, status domain.JobStatus) error {
	var query string
	switch status {
	case domain.JobStatusProcessing:
		query = `UPDATE jobs SET status = $2, started_at = NOW(), updated_at = NOW() WHERE id = $1`
	case domain.JobStatusCompleted:
		query = `UPDATE jobs SET status = $2, completed_at = NOW(), updated_at = NOW() WHERE id = $1`
	case domain.JobStatusFailed:
		query = `UPDATE jobs SET status = $2, updated_at = NOW() WHERE id = $1`
	default:
		query = `UPDATE jobs SET status = $2, updated_at = NOW() WHERE id = $1`
	}

	_, err := r.pool.Exec(ctx, query, jobID, status)
	return err
}

func buildListQuery() string {
	return `SELECT id, type, status, payload, scheduled_at, started_at, 
		completed_at, deleted_at, retry_count, max_retries, error_message, 
		correlation_id, created_at, updated_at 
		FROM jobs WHERE deleted_at IS NULL`
}

func buildListResponse(rows pgx.Rows) ([]domain.Job, error) {
	var jobs []domain.Job
	for rows.Next() {
		var job domain.Job
		err := rows.Scan(
			&job.ID,
			&job.Type,
			&job.Status,
			&job.Payload,
			&job.ScheduledAt,
			&job.StartedAt,
			&job.CompletedAt,
			&job.DeletedAt,
			&job.RetryCount,
			&job.MaxRetries,
			&job.ErrorMessage,
			&job.CorrelationID,
			&job.CreatedAt,
			&job.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}
