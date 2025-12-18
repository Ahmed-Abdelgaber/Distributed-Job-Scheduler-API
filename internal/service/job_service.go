package service

import (
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

// Job service - business logic layer
// TODO: Implement in Phase 2

var ErrJobNotFound = errors.New("job not found")

func ListJobs() ([]domain.Job, int, error) {
	jobs := []domain.Job{}
	file, err := os.Open("../../data/jobs.json")
	if err != nil {
		return nil, 0, err
	}
	defer file.Close()

	if err := json.NewDecoder(file).Decode(&jobs); err != nil {
		return nil, 0, err
	}
	return jobs, len(jobs), nil
}

func GetJob(id string) (domain.Job, error) {
	jobs, _, err := ListJobs()
	if err != nil {
		return domain.Job{}, err
	}
	for _, job := range jobs {
		if job.ID.String() == id {
			return job, nil
		}
	}
	return domain.Job{}, ErrJobNotFound
}

func FilterJobsByStatus(jobs []domain.Job, status string) ([]domain.Job, int) {
	filteredJobs := []domain.Job{}
	for _, job := range jobs {
		if job.Status == domain.JobStatus(status) {
			filteredJobs = append(filteredJobs, job)
		}
	}
	return filteredJobs, len(filteredJobs)
}

func FilterJobsByType(jobs []domain.Job, jobType string) ([]domain.Job, int) {
	filteredJobs := []domain.Job{}
	for _, job := range jobs {
		if job.Type == domain.JobType(jobType) {
			filteredJobs = append(filteredJobs, job)
		}
	}
	return filteredJobs, len(filteredJobs)
}

func CreateJob(job domain.Job) (domain.Job, error) {
	now := time.Now()
	job.ID = uuid.New()
	job.Status = domain.JobStatusPending
	job.CreatedAt = &now
	job.UpdatedAt = &now
	job.CorrelationID = uuid.New()
	jobs, _, err := ListJobs()
	if err != nil {
		return domain.Job{}, err
	}
	jobs = append(jobs, job)

	if err := save(jobs); err != nil {
		return domain.Job{}, err
	}

	return job, nil
}

func UpdateJobStatus(id string, status domain.JobStatus) (domain.Job, error) {
	jobs, _, err := ListJobs()
	if err != nil {
		return domain.Job{}, err
	}
	for i, job := range jobs {
		if job.ID.String() == id {
			jobs[i].Status = status
			if err := save(jobs); err != nil {
				return domain.Job{}, err
			}
			return jobs[i], nil
		}
	}
	return domain.Job{}, nil
}

func DeleteJob(id string) error {
	jobs, _, err := ListJobs()
	if err != nil {
		return err
	}
	for i, job := range jobs {
		if job.ID.String() == id {
			jobs = append(jobs[:i], jobs[i+1:]...)
			if err := save(jobs); err != nil {
				return err
			}
			return nil
		}
	}
	return nil
}

func save(jobs []domain.Job) error {
	file, err := os.Create("../../data/jobs.json")
	if err != nil {
		return err
	}
	defer file.Close()
	if err := json.NewEncoder(file).Encode(jobs); err != nil {
		return err
	}
	return nil
}
