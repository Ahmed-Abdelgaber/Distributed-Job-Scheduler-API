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

type APIConfig struct {
	Port string
}

type DatabaseConfig struct {
	Host            string
	Port            string
	User            string
	Password        string
	Database        string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	MinConns        int
}

type RabbitMQConfig struct {
	Host     string
	Port     string
	User     string
	Password string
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

func DefaultDatabaseConfig() DatabaseConfig {
	return DatabaseConfig{
		Host:            "localhost",
		Port:            "5432",
		User:            "postgres",
		Password:        "password",
		Database:        "jobscheduler",
		MaxOpenConns:    10,
		MaxIdleConns:    5,
		ConnMaxLifetime: 1 * time.Hour,
		MinConns:        2,
	}
}

func DefaultRabbitMQConfig() RabbitMQConfig {
	return RabbitMQConfig{
		Host:     "localhost",
		Port:     "5672",
		User:     "guest",
		Password: "guest",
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

func LoadDatabaseConfig() DatabaseConfig {
	cfg := DefaultDatabaseConfig()

	if v := os.Getenv("DATABASE_HOST"); v != "" {
		cfg.Host = v
	}

	if v := os.Getenv("DATABASE_PORT"); v != "" {
		cfg.Port = v
	}

	if v := os.Getenv("DATABASE_USER"); v != "" {
		cfg.User = v
	}

	if v := os.Getenv("DATABASE_PASSWORD"); v != "" {
		cfg.Password = v
	}

	if v := os.Getenv("DATABASE_NAME"); v != "" {
		cfg.Database = v
	}

	if v := os.Getenv("DATABASE_MAX_OPEN_CONNS"); v != "" {
		if count, err := strconv.Atoi(v); err == nil && count > 0 {
			cfg.MaxOpenConns = count
		}
	}

	if v := os.Getenv("DATABASE_MAX_IDLE_CONNS"); v != "" {
		if count, err := strconv.Atoi(v); err == nil && count > 0 {
			cfg.MaxIdleConns = count
		}
	}

	if v := os.Getenv("DATABASE_CONN_MAX_LIFETIME_SECONDS"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			cfg.ConnMaxLifetime = time.Duration(secs) * time.Second
		}
	}

	if v := os.Getenv("DATABASE_MIN_CONNS"); v != "" {
		if count, err := strconv.Atoi(v); err == nil && count > 0 {
			cfg.MinConns = count
		}
	}

	return cfg
}

func LoadRabbitMQConfig() RabbitMQConfig {
	cfg := DefaultRabbitMQConfig()

	if v := os.Getenv("RABBITMQ_HOST"); v != "" {
		cfg.Host = v
	}
	if v := os.Getenv("RABBITMQ_PORT"); v != "" {
		cfg.Port = v
	}
	if v := os.Getenv("RABBITMQ_USER"); v != "" {
		cfg.User = v
	}
	if v := os.Getenv("RABBITMQ_PASSWORD"); v != "" {
		cfg.Password = v
	}

	return cfg
}
