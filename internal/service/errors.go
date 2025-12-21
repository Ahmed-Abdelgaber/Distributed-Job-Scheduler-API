package service

import "errors"

// Service layer errors
var (
	// ErrJobNotFound is returned when a job cannot be found
	ErrJobNotFound = errors.New("job not found")

	// ErrInvalidJobID is returned when the job ID format is invalid
	ErrInvalidJobID = errors.New("invalid job ID format")

	// ErrInvalidStatusTransition is returned when attempting an invalid status change
	ErrInvalidStatusTransition = errors.New("invalid status transition")

	// ErrInvalidJobType is returned when the job type is invalid
	ErrInvalidJobType = errors.New("invalid job type")

	// ErrPayloadRequired is returned when payload is missing
	ErrPayloadRequired = errors.New("payload is required")

	// ErrMaxRetriesExceeded is returned when job has exceeded max retries
	ErrMaxRetriesExceeded = errors.New("max retries exceeded")
)
