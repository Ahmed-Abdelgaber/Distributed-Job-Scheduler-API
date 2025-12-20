package worker

import (
	"context"
	"encoding/json"
	"os"
	"sync"
	"time"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

type JobDispatcher interface {
	Start(ctx context.Context) <-chan domain.Job
	Stop()
}

type JSONDispatcher struct {
	pollInterval time.Duration
	jobs         chan domain.Job
	stopCh       chan struct{}
	once         sync.Once // Ensures Stop() is only executed once
	wg           sync.WaitGroup
}

func NewJSONDispatcher(pollInterval time.Duration, bufferSize int) *JSONDispatcher {
	return &JSONDispatcher{
		pollInterval: pollInterval,
		jobs:         make(chan domain.Job, bufferSize),
		stopCh:       make(chan struct{}),
	}
}

func (d *JSONDispatcher) Start(ctx context.Context) <-chan domain.Job {
	d.wg.Add(1)
	go d.poll(ctx)
	return d.jobs
}

func (d *JSONDispatcher) Stop() {
	d.once.Do(func() {
		close(d.stopCh)
		d.wg.Wait()   // Wait for poll goroutine to exit
		close(d.jobs) // Safe to close now - poll has exited
	})
}

func (d *JSONDispatcher) poll(ctx context.Context) {
	defer d.wg.Done()
	ticker := time.NewTicker(d.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.stopCh:
			return
		case <-ticker.C:
			d.fetchAndDispatch()
		}
	}
}

func (d *JSONDispatcher) fetchAndDispatch() {
	// Read jobs from JSON file
	file, err := os.Open("../../data/jobs.json")
	if err != nil {
		return // Log error in production
	}
	defer file.Close()
	var jobs []domain.Job
	if err := json.NewDecoder(file).Decode(&jobs); err != nil {
		return
	}
	// Find pending jobs and send to channel
	for _, job := range jobs {
		if job.Status == domain.JobStatusPending {
			d.jobs <- job // Send to workers
		}
	}
}
