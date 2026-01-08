# Distributed Job Scheduler API

[![Go Version](https://img.shields.io/badge/Go-1.21+-00ADD8?style=flat&logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A production-grade, scalable job scheduling system built with Go. Accepts job requests via REST API, queues them in RabbitMQ for distributed processing, executes them concurrently using worker pools, and stores execution logs and metadata in PostgreSQL.

## ✨ Features

- **REST API** - Full CRUD operations for job management with Gin framework
- **Distributed Processing** - RabbitMQ-based message queue with horizontal worker scaling
- **Worker Pool** - Configurable concurrent job execution with Go goroutines
- **Retry Logic** - Automatic retry with configurable max attempts for failed jobs
- **Scheduled Jobs** - Support for delayed job execution with cron-like scheduling
- **Health Monitoring** - Worker heartbeats and health check endpoints
- **Graceful Shutdown** - Proper cleanup and in-flight job handling
- **Observability** - Structured logging with correlation IDs
- **Soft Deletes** - Non-destructive job cancellation

## 🏗️ Architecture

```mermaid
graph LR
    Client[REST Client] -->|HTTP| API[API Server<br/>Port 8080]
    API -->|Publish Job| RMQ[RabbitMQ<br/>Message Broker]
    RMQ -->|jobs queue| W1[Worker 1]
    RMQ -->|jobs queue| W2[Worker 2]
    RMQ -->|jobs queue| W3[Worker N]
    
    W1 -->|in_progress| RMQ
    W2 -->|in_progress| RMQ
    W3 -->|in_progress| RMQ
    
    W1 -->|results| RMQ
    W2 -->|results| RMQ
    W3 -->|results| RMQ
    
    W1 -->|health| RMQ
    W2 -->|health| RMQ
    W3 -->|health| RMQ
    
    RMQ -->|Consume Events| OBS[Observer Service<br/>Port 8081]
    
    API -->|Read/Write| DB[(PostgreSQL<br/>Database)]
    OBS -->|Update Status| DB
    
    OBS -->|Retry Failed Jobs| RMQ
    
    style API fill:#4285f4,color:#fff
    style W1 fill:#34a853,color:#fff
    style W2 fill:#34a853,color:#fff
    style W3 fill:#34a853,color:#fff
    style OBS fill:#fbbc04,color:#000
    style RMQ fill:#ea4335,color:#fff
    style DB fill:#9334e9,color:#fff
```

### Components

| Component       | Responsibility                                                                        |
| --------------- | ------------------------------------------------------------------------------------- |
| **API Server**  | Accepts HTTP requests, validates input, persists jobs to DB, publishes to queue       |
| **RabbitMQ**    | Message broker with 4 queues: `jobs`, `results`, `in_progress`, `health`              |
| **Worker Pool** | Consumes jobs, executes webhooks/emails, publishes status updates                     |
| **Observer**    | Monitors job lifecycle, handles retries, tracks worker health, schedules delayed jobs |
| **PostgreSQL**  | Stores job metadata, execution logs, and audit trail                                  |

### Demo Flow

![Demo Flow](assets/demo_flow.png)

## 🚀 Quick Start

```bash
# Clone the repository
git clone https://github.com/mr-gaber/Distributed-Job-Scheduler-API.git
cd Distributed-Job-Scheduler-API

# Start all services with Docker Compose
docker compose up -d --build

# Wait for services to initialize (~30 seconds)
docker compose ps

# Run database migrations
make migrate

# Test the API
curl http://localhost:8080/api/v1/health
```

## 📋 Prerequisites

- **Go** 1.21 or higher
- **Docker** 20.10+ and **Docker Compose** 2.0+
- **Make** (optional, for convenience commands)

## 🛠️ Local Development

### 1. Install Dependencies

```bash
go mod download
```

### 2. Start Infrastructure

```bash
# Start PostgreSQL and RabbitMQ
docker compose up postgres rabbitmq -d
```

### 3. Run Database Migration

```bash
docker compose exec postgres psql -U postgres -d jobscheduler -f /docker-entrypoint-initdb.d/initialQuery.sql
```

### 4. Configure Environment

```bash
cp .env.example .env
# Edit .env with your configuration
```

### 5. Run Services

```bash
# Terminal 1 - API Server
go run cmd/api/main.go

# Terminal 2 - Observer Service
go run cmd/observer/main.go

# Terminal 3 - Worker Pool
go run cmd/worker/main.go
```

## 📡 API Reference

### Endpoints

| Method   | Endpoint           | Description              |
| -------- | ------------------ | ------------------------ |
| `GET`    | `/api/v1/health`   | Health check             |
| `POST`   | `/api/v1/jobs`     | Create a new job         |
| `GET`    | `/api/v1/jobs`     | List jobs with filtering |
| `GET`    | `/api/v1/jobs/:id` | Get job by ID            |
| `PUT`    | `/api/v1/jobs/:id` | Update job status        |
| `DELETE` | `/api/v1/jobs/:id` | Cancel/soft-delete job   |
| `GET`    | `/health` (8081)   | Observer health check    |

### Examples

#### Create a Webhook Job

```bash
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "type": "webhook",
    "payload": {
      "url": "https://httpbin.org/post",
      "method": "POST",
      "body": {"message": "Hello from Job Scheduler"}
    },
    "max_retries": 3
  }'
```

#### Create a Scheduled Job

```bash
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "type": "webhook",
    "payload": {"url": "https://example.com/webhook"},
    "scheduled_at": "2026-01-09T12:00:00Z"
  }'
```

#### List Jobs with Filters

```bash
# All pending jobs
curl "http://localhost:8080/api/v1/jobs?status=pending&limit=20"

# All webhook jobs
curl "http://localhost:8080/api/v1/jobs?type=webhook"
```

#### Get Job Details

```bash
curl http://localhost:8080/api/v1/jobs/{job-id}
```

#### Cancel a Job

```bash
curl -X DELETE http://localhost:8080/api/v1/jobs/{job-id}
```

## ⚙️ Configuration

Environment variables with defaults:

| Variable                        | Default        | Description                 |
| ------------------------------- | -------------- | --------------------------- |
| `DATABASE_HOST`                 | `localhost`    | PostgreSQL host             |
| `DATABASE_PORT`                 | `5432`         | PostgreSQL port             |
| `DATABASE_USER`                 | `postgres`     | Database user               |
| `DATABASE_PASSWORD`             | `password`     | Database password           |
| `DATABASE_NAME`                 | `jobscheduler` | Database name               |
| `RABBITMQ_HOST`                 | `localhost`    | RabbitMQ host               |
| `RABBITMQ_PORT`                 | `5672`         | RabbitMQ AMQP port          |
| `RABBITMQ_USER`                 | `guest`        | RabbitMQ user               |
| `RABBITMQ_PASSWORD`             | `guest`        | RabbitMQ password           |
| `WORKER_COUNT`                  | `3`            | Number of worker goroutines |
| `HEALTH_CHECK_INTERVAL_SECONDS` | `10`           | Worker heartbeat interval   |
| `SERVER_PORT`                   | `8080`         | API server port             |

See [.env.example](.env.example) for complete list.

## 📁 Project Structure

```
.
├── cmd/                    # Application entry points
│   ├── api/               # REST API server
│   ├── worker/            # Worker pool service
│   └── observer/          # Observer/scheduler service
├── internal/              # Private application code
│   ├── config/           # Configuration management
│   ├── domain/           # Domain models and types
│   ├── executor/         # Job execution implementations
│   ├── handler/          # HTTP handlers and routing
│   ├── observer/         # Observer service logic
│   ├── queue/            # RabbitMQ publisher/consumer
│   ├── repository/       # Database access layer
│   ├── service/          # Business logic layer
│   └── worker/           # Worker pool implementation
├── pkg/                   # Public reusable packages
├── migrations/           # SQL migration files
├── docker-compose.yml    # Docker Compose configuration
└── README.md             # This file
```

## 🐳 Docker Commands

```bash
# Start all services
make up

# Stop all services
make down

# View logs
make logs

# Build binaries locally
make build

# Run migrations
make migrate
```

## 📜 License

MIT License - see [LICENSE](LICENSE) file for details

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

---

**Built with Go, RabbitMQ, PostgreSQL, and Docker** 🚀
