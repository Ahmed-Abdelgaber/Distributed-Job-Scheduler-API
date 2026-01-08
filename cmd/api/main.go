package main

import (
	"os"
	"os/signal"
	"syscall"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/handler"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/queue"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/repository"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/service"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/pkg/logger"
)

// API server entry point
func main() {
	// Initialize logger
	isDevelopment := os.Getenv("SERVER_ENV") != "production"
	log := logger.New(isDevelopment)

	log.Info("Starting API server...")

	// Initialize database pool
	postgresPool := repository.NewPostgresPool()
	defer postgresPool.Close() // Ensure pool is closed on shutdown
	log.Info("Database connection established")

	// Initialize RabbitMQ connection
	rabbitMQ, err := queue.NewRabbitMQ()
	if err != nil {
		log.Fatal("Failed to connect to RabbitMQ", err)
	}
	defer rabbitMQ.Close()
	log.Info("RabbitMQ connection established")

	// Initialize Publisher
	publisher, err := queue.NewPublisher(rabbitMQ)
	if err != nil {
		log.Fatal("Failed to initialize publisher", err)
	}
	defer publisher.Close()

	// Wire up dependencies
	jobRepository := repository.NewJobRepository(postgresPool.GetPool())
	jobService := service.NewJobService(jobRepository, publisher)
	jobHandler := handler.NewJobHandler(jobService)

	// Setup router with handler and logging middleware
	router := handler.SetupRouter(jobHandler, log)

	// Graceful shutdown
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Warn("Shutdown signal received, cleaning up...")
		postgresPool.Close()
		os.Exit(0)
	}()

	port := os.Getenv("SERVER_PORT")
	if port == "" {
		port = "8080"
	}

	log.Infof("API server listening on port %s", port)
	if err := router.Run(":" + port); err != nil {
		log.Fatal("Failed to start server", err)
	}
}
