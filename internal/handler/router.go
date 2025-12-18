package handler

// Gin router setup and route registration
// TODO: Implement in Phase 2
import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func SetupRouter() *gin.Engine {
	router := gin.Default()

	// Register routes
	api := router.Group("/api/v1")
	api.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"message": "OK"})
	})

	// Register job routes
	job := api.Group("/jobs")
	job.POST("", createJobHandler)
	job.GET("", listJobsHandler)
	job.GET("/:id", getJobHandler)
	job.PUT("/:id", updateJobHandler)
	job.DELETE("/:id", deleteJobHandler)

	return router
}
