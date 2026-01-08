package handler

// Gin router setup and route registration

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/pkg/logger"
)

func SetupRouter(jobHandler *JobHandler, log *logger.Logger) *gin.Engine {
	// Set Gin to release mode in production
	gin.SetMode(gin.ReleaseMode)

	router := gin.New()

	// Add recovery middleware
	router.Use(gin.Recovery())

	// Add structured logging middleware
	router.Use(logger.GinMiddleware(log))

	// Register routes
	api := router.Group("/api/v1")
	api.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"message": "OK"})
	})

	// Register job routes
	job := api.Group("/jobs")
	job.POST("", jobHandler.CreateJobHandler)
	job.GET("", jobHandler.ListJobsHandler)
	job.GET("/:id", jobHandler.GetJobHandler)
	job.PUT("/:id", jobHandler.UpdateJobHandler)
	job.DELETE("/:id", jobHandler.DeleteJobHandler)

	return router
}
