package main

import (
	"context"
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
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/pkg/logger"
)

func main() {
	// Initialize logger
	isDevelopment := os.Getenv("SERVER_ENV") != "production"
	log := logger.New(isDevelopment)

	log.Info("Starting Worker service...")

	// Load configuration
	cfg := config.LoadWorkerConfig()
	log.WithField("worker_count", cfg.WorkerCount).Info("Worker configuration loaded")

	results := make(chan worker.WorkerResult)
	healthCheck := make(chan domain.HealthCheckRecord)
	inprogress := make(chan queue.InProgressMessage)
	ctx, cancel := context.WithCancel(context.Background())

	// Connect to RabbitMQ
	rabbitMQ, err := queue.NewRabbitMQ()
	if err != nil {
		log.Fatal("Failed to connect to RabbitMQ", err)
	}
	defer rabbitMQ.Close()
	log.Info("RabbitMQ connection established")

	// Create Consumer
	consumer, err := queue.NewConsumer(rabbitMQ, cfg.WorkerCount)
	if err != nil {
		log.Fatal("Failed to create consumer", err)
	}
	defer consumer.Close()

	// Create Publisher
	publisher, err := queue.NewPublisher(rabbitMQ)
	if err != nil {
		log.Fatal("Failed to create publisher", err)
	}
	defer publisher.Close()

	// Create dispatcher
	dispatcher := worker.NewRabbitMQDispatcher(consumer)
	jobs, err := dispatcher.Start(ctx)
	if err != nil {
		log.Fatal("Failed to start dispatcher", err)
	}
	log.Info("Job dispatcher started")

	// Create executor
	webhookExecutor := executor.NewWebhookJobExecutor()

	// Start workers based on config
	var workerWg sync.WaitGroup
	for i := 1; i <= cfg.WorkerCount; i++ {
		workerWg.Add(1)
		w := worker.NewWorker(i, webhookExecutor, cfg.HealthCheckInterval)
		go w.Start(ctx, jobs, &workerWg, results, healthCheck, inprogress)
	}
	log.WithField("worker_count", cfg.WorkerCount).Info("Workers started")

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
							log.WithFields(map[string]interface{}{
								"job_id":    result.JobID,
								"worker_id": result.WorkerID,
							}).Error("Failed to publish result", err)
						} else {
							log.WithFields(map[string]interface{}{
								"job_id":    result.JobID,
								"worker_id": result.WorkerID,
								"status":    result.Status,
							}).Info("Job result published")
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
					log.WithFields(map[string]interface{}{
						"job_id":    result.JobID,
						"worker_id": result.WorkerID,
					}).Error("Failed to publish result", err)
				} else {
					log.WithFields(map[string]interface{}{
						"job_id":    result.JobID,
						"worker_id": result.WorkerID,
						"status":    result.Status,
					}).Info("Job result published")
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
					log.WithFields(map[string]interface{}{
						"job_id":    message.JobID,
						"worker_id": message.WorkerID,
					}).Error("Failed to publish in-progress event", err)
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
					log.WithField("worker_id", message.WorkerID).Error("Failed to publish health check", err)
				}
			}
		}
	}()

	log.Infof("Worker service running with %d workers. Press Ctrl+C to stop.", cfg.WorkerCount)

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Warn("Shutdown signal received, gracefully stopping workers...")

	// 1. Cancel context to signal all goroutines to stop
	cancel()

	// 2. Wait for all workers to finish processing
	workerWg.Wait()
	log.Info("All workers stopped")

	// 3. Close result channels
	close(results)
	close(healthCheck)
	close(inprogress)

	// 4. Wait for internal goroutines to finish draining
	internalWg.Wait()

	log.Info("Worker service shutdown complete")
}
