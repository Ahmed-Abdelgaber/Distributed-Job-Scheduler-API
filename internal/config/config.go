package config

import (
	"os"
	"strconv"
	"time"
)

// Configuration loading from environment variables

// WorkerConfig holds all configurable values for the worker pool
type WorkerConfig struct {
	// Number of workers in the pool
	WorkerCount int
	// Interval between health check reports from workers
	HealthCheckInterval time.Duration
	// Interval for checking stuck workers
	StuckCheckInterval time.Duration
	// Threshold for considering a worker stuck
	StuckThreshold time.Duration
	// Interval for polling jobs from the dispatcher
	PollInterval time.Duration
	// Buffer size for the job channel
	JobChannelBuffer int
	// Port for the worker health endpoint
	HealthPort string
}

// DefaultWorkerConfig returns a WorkerConfig with sensible defaults
func DefaultWorkerConfig() WorkerConfig {
	return WorkerConfig{
		WorkerCount:         3,
		HealthCheckInterval: 10 * time.Second,
		StuckCheckInterval:  15 * time.Second,
		StuckThreshold:      30 * time.Second,
		PollInterval:        5 * time.Second,
		JobChannelBuffer:    10,
		HealthPort:          ":8081",
	}
}

// LoadWorkerConfig loads configuration from environment variables with defaults
func LoadWorkerConfig() WorkerConfig {
	cfg := DefaultWorkerConfig()

	if v := os.Getenv("WORKER_COUNT"); v != "" {
		if count, err := strconv.Atoi(v); err == nil && count > 0 {
			cfg.WorkerCount = count
		}
	}

	if v := os.Getenv("HEALTH_CHECK_INTERVAL_SECONDS"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			cfg.HealthCheckInterval = time.Duration(secs) * time.Second
		}
	}

	if v := os.Getenv("STUCK_CHECK_INTERVAL_SECONDS"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			cfg.StuckCheckInterval = time.Duration(secs) * time.Second
		}
	}

	if v := os.Getenv("STUCK_THRESHOLD_SECONDS"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			cfg.StuckThreshold = time.Duration(secs) * time.Second
		}
	}

	if v := os.Getenv("POLL_INTERVAL_SECONDS"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			cfg.PollInterval = time.Duration(secs) * time.Second
		}
	}

	if v := os.Getenv("JOB_CHANNEL_BUFFER"); v != "" {
		if size, err := strconv.Atoi(v); err == nil && size > 0 {
			cfg.JobChannelBuffer = size
		}
	}

	if v := os.Getenv("WORKER_HEALTH_PORT"); v != "" {
		cfg.HealthPort = v
	}

	return cfg
}
