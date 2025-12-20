package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Job struct {
	ID            uuid.UUID       `json:"ID"`
	Type          string          `json:"Type"`
	Status        string          `json:"Status"`
	Payload       json.RawMessage `json:"Payload"`
	ScheduledAt   *time.Time      `json:"ScheduledAt"`
	CreatedAt     *time.Time      `json:"CreatedAt"`
	UpdatedAt     *time.Time      `json:"UpdatedAt"`
	DeletedAt     *time.Time      `json:"DeletedAt"`
	StartedAt     *time.Time      `json:"StartedAt"`
	FinishedAt    *time.Time      `json:"FinishedAt"`
	RetryCount    int             `json:"RetryCount"`
	MaxRetries    int             `json:"MaxRetries"`
	Error         string          `json:"Error"`
	CorrelationID uuid.UUID       `json:"CorrelationID"`
}

func main() {
	ctx := context.Background()

	// Connect to database
	pool, err := pgxpool.New(ctx, "postgres://postgres:password@localhost:5432/jobscheduler")
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer pool.Close()

	// Read JSON file
	data, err := os.ReadFile("data/jobs.json")
	if err != nil {
		log.Fatalf("Failed to read jobs.json: %v", err)
	}

	var jobs []Job
	if err := json.Unmarshal(data, &jobs); err != nil {
		log.Fatalf("Failed to parse JSON: %v", err)
	}

	// Insert jobs
	inserted := 0
	skipped := 0
	for _, job := range jobs {
		// Skip jobs with empty type (they violate NOT NULL constraint)
		if job.Type == "" {
			fmt.Printf("Skipping job %s: empty type\n", job.ID)
			skipped++
			continue
		}

		// Handle null payload
		payload := job.Payload
		if payload == nil || string(payload) == "null" {
			payload = json.RawMessage(`{}`)
		}

		_, err := pool.Exec(ctx, `
			INSERT INTO jobs (
				id, type, status, payload, scheduled_at, started_at, completed_at, 
				deleted_at, retry_count, max_retries, error_message, correlation_id, 
				created_at, updated_at
			) VALUES ($1, $2::job_type, $3::job_status, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
			ON CONFLICT (id) DO NOTHING
		`,
			job.ID, job.Type, job.Status, payload, job.ScheduledAt, job.StartedAt, job.FinishedAt,
			job.DeletedAt, job.RetryCount, job.MaxRetries, job.Error, job.CorrelationID,
			job.CreatedAt, job.UpdatedAt,
		)
		if err != nil {
			fmt.Printf("Failed to insert job %s: %v\n", job.ID, err)
			continue
		}
		inserted++
	}

	fmt.Printf("\nSeeding complete: %d inserted, %d skipped\n", inserted, skipped)
}
