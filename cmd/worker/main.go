package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/config"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/executor"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/queue"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/worker"
)

func main() {
	// Load configuration
	cfg := config.LoadWorkerConfig()

	results := make(chan worker.WorkerResult)
	healthCheck := make(chan domain.HealthCheckRecord)
	inprogress := make(chan queue.InProgressMessage)
	ctx, cancel := context.WithCancel(context.Background())

	// Connect to RabbitMQ
	rabbitMQ, err := queue.NewRabbitMQ()
	if err != nil {
		fmt.Printf("Failed to connect to RabbitMQ: %v\n", err)
		os.Exit(1)
	}
	defer rabbitMQ.Close()

	// Create Consumer
	// Use WorkerCount as prefetch value for optimal parallel processing
	consumer, err := queue.NewConsumer(rabbitMQ, cfg.WorkerCount)
	if err != nil {
		fmt.Printf("Failed to create consumer: %v\n", err)
		os.Exit(1)
	}
	defer consumer.Close()

	// Create Publisher
	publisher, err := queue.NewPublisher(rabbitMQ)
	if err != nil {
		fmt.Printf("Failed to create publisher: %v\n", err)
		os.Exit(1)
	}
	defer publisher.Close()

	// Create dispatcher
	// Note: RabbitMQDispatcher doesn't use PollBuffer, RabbitMQ handles buffering.
	dispatcher := worker.NewRabbitMQDispatcher(consumer)
	jobs, err := dispatcher.Start(ctx)
	if err != nil {
		fmt.Printf("Failed to start dispatcher: %v\n", err)
		os.Exit(1)
	}

	// Create executor
	webhookExecutor := executor.NewWebhookJobExecutor()

	// Start workers based on config
	var workerWg sync.WaitGroup
	for i := 1; i <= cfg.WorkerCount; i++ {
		workerWg.Add(1)
		w := worker.NewWorker(i, webhookExecutor, cfg.HealthCheckInterval)
		go w.Start(ctx, jobs, &workerWg, results, healthCheck, inprogress)
	}

	// WaitGroup for internal goroutines
	var internalWg sync.WaitGroup

	// Results collector goroutine
	internalWg.Add(1)
	go func() {
		defer internalWg.Done()
		for {
			select {
			case <-ctx.Done():
				// Drain any remaining results after context cancellation
				for {
					select {
					case result, ok := <-results:
						if !ok {
							return
						}
						err := publisher.PublishResult(context.Background(), queue.ResultMessage{
							JobID:        result.JobID,
							Success:      result.Status == domain.JobStatusCompleted,
							ErrorMessage: result.Message,
							ExecutedAt:   time.Now(),
							WorkerID:     result.WorkerID,
						})
						if err != nil {
							fmt.Printf("Failed to publish result for job %s: %v\n", result.JobID, err)
						} else {
							fmt.Printf("Job %s %s by worker %s\n", result.JobID, result.Status, result.WorkerID)
						}
					default:
						return
					}
				}
			case result, ok := <-results:
				if !ok {
					return
				}
				err := publisher.PublishResult(context.Background(), queue.ResultMessage{
					JobID:        result.JobID,
					Success:      result.Status == domain.JobStatusCompleted,
					ErrorMessage: result.Message,
					ExecutedAt:   time.Now(),
					WorkerID:     result.WorkerID,
				})
				if err != nil {
					fmt.Printf("Failed to publish result for job %s: %v\n", result.JobID, err)
				} else {
					fmt.Printf("Job %s %s by worker %s\n", result.JobID, result.Status, result.WorkerID)
				}
			}
		}
	}()

	// In-progress collector goroutine
	internalWg.Add(1)
	go func() {
		defer internalWg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case message, ok := <-inprogress:
				if !ok {
					return
				}
				err := publisher.PublishInProgress(context.Background(), message)
				if err != nil {
					fmt.Printf("Failed to publish in-progress event for job %s: %v\n", message.JobID, err)
				} else {
					fmt.Printf("Job %s in progress by worker %s\n", message.JobID, message.WorkerID)
				}
			}
		}
	}()

	// Health publisher goroutine
	internalWg.Add(1)
	go func() {
		defer internalWg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case message, ok := <-healthCheck:
				if !ok {
					return
				}
				err := publisher.PublishHealth(context.Background(), queue.HealthCheckMessage{
					WorkerID:  message.WorkerID,
					Timestamp: message.Timestamp,
					Status:    "ONLINE",
				})
				if err != nil {
					fmt.Printf("Failed to publish health check for worker %s: %v\n", message.WorkerID, err)
				}
			}
		}
	}()

	fmt.Printf("Worker started with %d workers. Press Ctrl+C to stop.\n", cfg.WorkerCount)

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	fmt.Println("Shutting down...")

	// 1. Cancel context to signal all goroutines to stop
	cancel()

	// 2. Stop dispatcher (RabbitMQ handles its own close if channels are derived, but we close via context cancel)
	// RabbitMQDispatcher doesn't have a Stop() method because it relies on ctx.Done() in Consumer. Start returned just a channel.

	// 3. Wait for all workers to finish processing
	workerWg.Wait()

	// 4. Now safe to close result channels - workers have exited
	close(results)
	close(healthCheck)
	close(inprogress)

	// 5. Wait for internal goroutines to finish draining
	internalWg.Wait()

	// 6. Graceful HTTP server shutdown (REMOVED)

	fmt.Println("Done")
}
