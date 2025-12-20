-- Initial Schema Migration for Job Scheduler
-- Creates jobs and job_logs tables with PostgreSQL ENUMs

-- Create ENUM types
CREATE TYPE job_status AS ENUM ('pending', 'scheduled', 'processing', 'completed', 'failed', 'cancelled');

CREATE TYPE job_type AS ENUM ('webhook', 'email');

-- Create jobs table
CREATE TABLE jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid (),
    type job_type NOT NULL,
    status job_status NOT NULL DEFAULT 'pending',
    payload JSONB NOT NULL,
    scheduled_at TIMESTAMP WITH TIME ZONE,
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    deleted_at TIMESTAMP WITH TIME ZONE,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    created_by VARCHAR(255),
    updated_by VARCHAR(255),
    deleted_by VARCHAR(255),
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    error_message TEXT,
    correlation_id UUID DEFAULT gen_random_uuid (),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- Indexes for jobs table
CREATE INDEX idx_jobs_status ON jobs (status);

CREATE INDEX idx_jobs_scheduled_at ON jobs (scheduled_at)
WHERE
    status = 'scheduled'::job_status;

CREATE INDEX idx_jobs_type ON jobs(type);

-- Create job_logs table
CREATE TABLE job_logs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid (),
    job_id UUID NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    level VARCHAR(10) NOT NULL,
    message TEXT NOT NULL,
    metadata JSONB,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- Index for job_logs
CREATE INDEX idx_job_logs_job_id ON job_logs (job_id);