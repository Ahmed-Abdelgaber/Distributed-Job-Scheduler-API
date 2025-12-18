package main

import "github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/handler"

// API server entry point
// TODO: Implement in Phase 1
func main() {
	router := handler.SetupRouter()
	router.Run(":8080")
}
