package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/handler"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/queue"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/repository"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/service"
)

// API server entry point
func main() {
	// Initialize database pool
	postgresPool := repository.NewPostgresPool()
	defer postgresPool.Close() // Ensure pool is closed on shutdown

	// Initialize RabbitMQ connection
	rabbitMQ, err := queue.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Failed to connect to RabbitMQ: %v", err)
	}
	defer rabbitMQ.Close()

	// Initialize Publisher
	publisher, err := queue.NewPublisher(rabbitMQ)
	if err != nil {
		log.Fatalf("Failed to initialize publisher: %v", err)
	}
	defer publisher.Close()

	// Wire up dependencies
	jobRepository := repository.NewJobRepository(postgresPool.GetPool())
	jobService := service.NewJobService(jobRepository, publisher)
	jobHandler := handler.NewJobHandler(jobService)

	// Setup router with handler
	router := handler.SetupRouter(jobHandler)

	// Graceful shutdown
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("Shutting down...")
		postgresPool.Close()
		os.Exit(0)
	}()

	log.Println("Starting API server on :8080")
	router.Run(":8080")
}
