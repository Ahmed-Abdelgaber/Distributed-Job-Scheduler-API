package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/handler"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/observer"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/queue"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/repository"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/service"
)

func main() {
	// 1. Initialize DB Connection
	pgPool := repository.NewPostgresPool()
	defer pgPool.Close()

	// 2. Initialize RabbitMQ Connection
	rabbitMQ, err := queue.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Failed to connect to RabbitMQ: %v", err)
	}
	defer rabbitMQ.Close()

	// 2.5 Initialize Publisher (for Retries)
	publisher, err := queue.NewPublisher(rabbitMQ)
	if err != nil {
		log.Fatalf("Failed to initialize publisher: %v", err)
	}
	defer publisher.Close()

	// 3. Initialize Repositories and Service
	jobRepo := repository.NewJobRepository(pgPool.GetPool())
	healthCheckRepo := repository.NewHealthCheckRepository(pgPool.GetPool())
	obsService := observer.NewObserverService(jobRepo, healthCheckRepo, publisher)
	healthCheckService := service.NewHealthCheckService(healthCheckRepo)
	healthCheckHandler := handler.NewHealthCheckHandler(healthCheckService)

	// 4. Initialize Queue Consumer
	consumer, err := queue.NewConsumer(rabbitMQ, 100) // Prefetch 100 efficient for status updates
	if err != nil {
		log.Fatalf("Failed to initialize consumer: %v", err)
	}
	defer consumer.Close()

	// 5. Setup Graceful Shutdown Context
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 6. Start Consumers
	inProgressCh, err := consumer.ConsumeInProgress(ctx)
	if err != nil {
		log.Fatalf("Failed to start InProgress consumer: %v", err)
	}

	resultsCh, err := consumer.ConsumeResults(ctx)
	if err != nil {
		log.Fatalf("Failed to start Results consumer: %v", err)
	}

	healthCh, err := consumer.ConsumeHealthCheck(ctx)
	if err != nil {
		log.Fatalf("Failed to start HealthCheck consumer: %v", err)
	}

	// 7. Process Messages
	var observerWg sync.WaitGroup
	observerWg.Add(1)
	go func() {
		defer observerWg.Done()
		log.Println("Listening for InProgress events...")
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-inProgressCh:
				if !ok {
					return
				}
				if err := obsService.HandleInProgress(ctx, msg.InProgressMessage); err != nil {
					log.Printf("Failed to handle InProgress job %s: %v", msg.JobID, err)
					msg.Nack(true) // Retry transient errors
				} else {
					// log.Printf("Job %s marked as processing", msg.JobID)
					msg.Ack()
				}
			}
		}
	}()

	observerWg.Add(1)
	go func() {
		defer observerWg.Done()
		log.Println("Listening for Result events...")
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-resultsCh:
				if !ok {
					return
				}
				if err := obsService.HandleResult(ctx, msg.ResultMessage); err != nil {
					log.Printf("Failed to handle Result for job %s: %v", msg.JobID, err)
					msg.Nack(true) // Retry DB updates
				} else {
					// log.Printf("Job %s status updated: success=%v", msg.JobID, msg.Success)
					msg.Ack()
				}
			}
		}
	}()

	observerWg.Add(1)
	go func() {
		defer observerWg.Done()
		log.Println("Listening for HealthCheck events...")
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-healthCh:
				if !ok {
					return
				}
				if err := obsService.HandleHealthCheck(ctx, msg.HealthCheckMessage); err != nil {
					log.Printf("Failed to handle HealthCheck for job %s: %v", msg.WorkerID, err)
					msg.Nack(true) // Retry DB updates
				} else {
					// log.Printf("Job %s status updated: success=%v", msg.JobID, msg.Success)
					msg.Ack()
				}
			}
		}
	}()

	observerWg.Add(1)
	go func() {
		defer observerWg.Done()
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		log.Println("Listening for Scheduled events...")
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := obsService.HandleScheduledJobs(ctx); err != nil {
					log.Printf("Failed to handle Scheduled job: %v", err)
				}
			}
		}
	}()

	go func() {
		router := gin.Default()
		router.GET("/health", healthCheckHandler.GetHealthCheck)
		router.Run(":8081")
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	log.Println("Observer service started. Press Ctrl+C to stop.")

	// Wait for termination signal
	<-sigCh
	log.Println("Shutting down observer...")

	cancel()
	observerWg.Wait()
}
