package domain

// ListJobsOptions contains filtering and pagination options for listing jobs
// This is a domain type used by service and repository layers
type ListJobsOptions struct {
	Status JobStatus // "" = no filter
	Type   JobType   // "" = no filter
	Limit  int       // 0 = use default
	Offset int
}

// DefaultListOptions returns sensible defaults
func DefaultListOptions() ListJobsOptions {
	return ListJobsOptions{
		Limit:  10,
		Offset: 0,
	}
}
