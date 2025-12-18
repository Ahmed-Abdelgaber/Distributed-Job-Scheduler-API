package handler

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/service"
)

// HTTP handlers for job endpoints
// TODO: Implement in Phase 2
func listJobsHandler(c *gin.Context) {
	var req ListJobsRequest

	// ShouldBindQuery binds query params to struct
	if err := c.ShouldBindQuery(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	jobs, total, err := service.ListJobs()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if req.Status != "" {
		jobs, total = service.FilterJobsByStatus(jobs, req.Status)
	}

	if req.Type != "" {
		jobs, total = service.FilterJobsByType(jobs, req.Type)
	}

	if req.Offset > 0 && req.Offset < total {
		jobs = jobs[req.Offset:]
	}

	if req.Limit > 0 && req.Limit < total {
		jobs = jobs[:req.Limit]
	}

	c.JSON(http.StatusOK, ListJobsResponse{
		Jobs:    jobs,
		Total:   total,
		Limit:   req.Limit,
		Offset:  req.Offset,
		HasMore: req.Offset+req.Limit < total,
	})
}

func getJobHandler(c *gin.Context) {
	var req GetJobRequest
	if err := c.ShouldBindUri(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	job, err := service.GetJob(req.ID)
	if err != nil {
		if errors.Is(err, service.ErrJobNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, GetJobResponse{Job: job})
}

func createJobHandler(c *gin.Context) {
	var req CreateJobRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	job, err := service.CreateJob(req.ToDomain())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, CreateJobResponse{Job: job})
}

func updateJobHandler(c *gin.Context) {
	var req UpdateJobRequest
	if err := c.ShouldBindUri(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	job, err := service.UpdateJobStatus(req.ID, domain.JobStatus(req.Status))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, UpdateJobResponse{Job: job})
}

func deleteJobHandler(c *gin.Context) {
	var req DeleteJobRequest
	if err := c.ShouldBindUri(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if err := service.DeleteJob(req.ID); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "OK"})
}
