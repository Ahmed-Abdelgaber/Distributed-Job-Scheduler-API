package repository

import "errors"

// Repository layer errors
var (
	// ErrNotFound is returned when a record is not found in the database
	ErrNotFound = errors.New("record not found")

	// ErrDuplicateKey is returned when attempting to insert a duplicate key
	ErrDuplicateKey = errors.New("duplicate key violation")

	// ErrDatabase is returned for general database errors
	ErrDatabase = errors.New("database error")

	// ErrInvalidQuery is returned when a query is malformed
	ErrInvalidQuery = errors.New("invalid query")
)
