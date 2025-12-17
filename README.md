# Distributed Job Scheduler API

A REST API-based job scheduling system that accepts job requests via HTTP, queues them in RabbitMQ for distributed processing, executes them concurrently using Go worker pools, and stores execution logs and job metadata in PostgreSQL.

## Architecture

```
┌─────────────┐
│  REST API   │ ← Gin framework, JWT auth
│   Server    │ ← Handles job creation, querying, cancellation
└──────┬──────┘
       │ publishes job
       ↓
┌─────────────┐
│  RabbitMQ   │ ← Message broker (distributed queue)
│   Queue     │ ← Jobs wait here for available workers
└──────┬──────┘
       │ consumes
       ↓
┌─────────────┐
│   Worker    │ ← Multiple instances can run (horizontal scaling)
│    Pool     │ ← Goroutines execute jobs concurrently
│  (Service)  │ ← Stateless, can scale to N instances
└──────┬──────┘
       │ writes logs/status
       ↓
┌─────────────┐
│ PostgreSQL  │ ← Job metadata, execution logs, audit trail
│  Database   │ ← Durable storage
└─────────────┘
```

## Features

- **Job Types**: Webhook (HTTP requests) and Email notifications
- **Distributed Processing**: RabbitMQ-based queue with multiple workers
- **Retry Logic**: Exponential backoff with dead letter queues
- **Authentication**: JWT-based API security
- **Observability**: Structured logging with correlation IDs

## Getting Started

TODO: Add setup instructions

## API Endpoints

- `POST /api/v1/jobs` - Create a new job
- `GET /api/v1/jobs/:id` - Get job by ID
- `GET /api/v1/jobs` - List jobs with filtering
- `DELETE /api/v1/jobs/:id` - Cancel a pending job
- `GET /health` - Health check

## License

MIT
