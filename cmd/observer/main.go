package main

import (
	"context"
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
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/pkg/logger"
)

func main() {
	// Initialize logger
	isDevelopment := os.Getenv("SERVER_ENV") != "production"
	log := logger.New(isDevelopment)

	log.Info("Starting Observer service...")

	// 1. Initialize DB Connection
	pgPool := repository.NewPostgresPool()
	defer pgPool.Close()
	log.Info("Database connection established")

	// 2. Initialize RabbitMQ Connection
	rabbitMQ, err := queue.NewRabbitMQ()
	if err != nil {
		log.Fatal("Failed to connect to RabbitMQ", err)
	}
	defer rabbitMQ.Close()
	log.Info("RabbitMQ connection established")

	// 2.5 Initialize Publisher (for Retries)
	publisher, err := queue.NewPublisher(rabbitMQ)
	if err != nil {
		log.Fatal("Failed to initialize publisher", err)
	}
	defer publisher.Close()

	// 3. Initialize Repositories and Service
	jobRepo := repository.NewJobRepository(pgPool.GetPool())
	healthCheckRepo := repository.NewHealthCheckRepository(pgPool.GetPool())
	obsService := observer.NewObserverService(jobRepo, healthCheckRepo, publisher)
	healthCheckService := service.NewHealthCheckService(healthCheckRepo)
	healthCheckHandler := handler.NewHealthCheckHandler(healthCheckService)

	// 4. Initialize Queue Consumer
	consumer, err := queue.NewConsumer(rabbitMQ, 100)
	if err != nil {
		log.Fatal("Failed to initialize consumer", err)
	}
	defer consumer.Close()

	// 5. Setup Graceful Shutdown Context
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 6. Start Consumers
	inProgressCh, err := consumer.ConsumeInProgress(ctx)
	if err != nil {
		log.Fatal("Failed to start InProgress consumer", err)
	}

	resultsCh, err := consumer.ConsumeResults(ctx)
	if err != nil {
		log.Fatal("Failed to start Results consumer", err)
	}

	healthCh, err := consumer.ConsumeHealthCheck(ctx)
	if err != nil {
		log.Fatal("Failed to start HealthCheck consumer", err)
	}

	// 7. Process Messages
	var observerWg sync.WaitGroup
	observerWg.Add(1)
	go func() {
		defer observerWg.Done()
		log.Info("Listening for InProgress events...")
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-inProgressCh:
				if !ok {
					return
				}
				if err := obsService.HandleInProgress(ctx, msg.InProgressMessage); err != nil {
					log.WithField("job_id", msg.JobID).Error("Failed to handle InProgress", err)
					msg.Nack(true)
				} else {
					msg.Ack()
				}
			}
		}
	}()

	observerWg.Add(1)
	go func() {
		defer observerWg.Done()
		log.Info("Listening for Result events...")
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-resultsCh:
				if !ok {
					return
				}
				if err := obsService.HandleResult(ctx, msg.ResultMessage); err != nil {
					log.WithField("job_id", msg.JobID).Error("Failed to handle Result", err)
					msg.Nack(true)
				} else {
					msg.Ack()
				}
			}
		}
	}()

	observerWg.Add(1)
	go func() {
		defer observerWg.Done()
		log.Info("Listening for HealthCheck events...")
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-healthCh:
				if !ok {
					return
				}
				if err := obsService.HandleHealthCheck(ctx, msg.HealthCheckMessage); err != nil {
					log.WithField("worker_id", msg.WorkerID).Error("Failed to handle HealthCheck", err)
					msg.Nack(true)
				} else {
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
		log.Info("Listening for Scheduled events...")
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := obsService.HandleScheduledJobs(ctx); err != nil {
					log.Error("Failed to handle Scheduled jobs", err)
				}
			}
		}
	}()

	// Start health endpoint
	go func() {
		gin.SetMode(gin.ReleaseMode)
		router := gin.New()
		router.Use(gin.Recovery())
		router.GET("/health", healthCheckHandler.GetHealthCheck)

		port := "8081"
		log.Infof("Observer health endpoint listening on port %s", port)
		if err := router.Run(":" + port); err != nil {
			log.Error("Failed to start health endpoint", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	log.Info("Observer service running. Press Ctrl+C to stop.")

	// Wait for termination signal
	<-sigCh
	log.Warn("Shutdown signal received, stopping observer...")

	cancel()
	observerWg.Wait()

	log.Info("Observer service shutdown complete")
}
