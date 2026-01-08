package logger

import (
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// GinMiddleware returns a Gin middleware for structured request/response logging
func GinMiddleware(log *Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		// Start timer
		start := time.Now()

		// Get or generate correlation ID
		correlationID := c.GetHeader("X-Correlation-ID")
		if correlationID == "" {
			correlationID = uuid.New().String()
		}

		// Set correlation ID in response header
		c.Header("X-Correlation-ID", correlationID)

		// Store correlation ID in context
		c.Set(string(CorrelationIDKey), correlationID)

		// Create logger with correlation ID
		reqLogger := log.WithCorrelationID(correlationID).WithFields(map[string]interface{}{
			"method": c.Request.Method,
			"path":   c.Request.URL.Path,
			"ip":     c.ClientIP(),
		})

		// Log request
		reqLogger.Info("incoming request")

		// Process request
		c.Next()

		// Calculate latency
		latency := time.Since(start)

		// Log response
		reqLogger.WithFields(map[string]interface{}{
			"status":  c.Writer.Status(),
			"latency": latency.String(),
			"size":    c.Writer.Size(),
		}).Infof("request completed in %s", latency)

		// Log errors if any
		if len(c.Errors) > 0 {
			for _, e := range c.Errors {
				reqLogger.Error("request error", e.Err)
			}
		}
	}
}
