package handler

// Gin router setup and route registration

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func SetupRouter(jobHandler *JobHandler) *gin.Engine {
	router := gin.Default()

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
