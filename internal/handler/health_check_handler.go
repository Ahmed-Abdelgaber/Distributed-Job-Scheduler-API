package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/service"
)

type HealthCheckHandler struct {
	service service.HealthCheckService
}

func NewHealthCheckHandler(service service.HealthCheckService) HealthCheckHandler {
	return HealthCheckHandler{service: service}
}

func (h *HealthCheckHandler) GetHealthCheck(c *gin.Context) {
	clusterStatus, err := h.service.GetHealthCheck(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"cluster_workers": clusterStatus.ClusterWorkers,
		"total_workers":   clusterStatus.TotalWorkers,
		"stuck_workers":   clusterStatus.StuckWorkers,
		"running_workers": clusterStatus.RunnigWorkers,
	})
}
