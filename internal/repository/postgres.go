package repository

import (
	"context"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/config"
)

// PostgreSQL connection and pool management
// Designed to be swappable with other database implementations

type PostgresPool struct {
	pool *pgxpool.Pool
}

func NewPostgresPool() *PostgresPool {
	ctx := context.Background()
	databaseConfig := config.LoadDatabaseConfig()

	connString := fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		databaseConfig.User,
		databaseConfig.Password,
		databaseConfig.Host,
		databaseConfig.Port,
		databaseConfig.Database,
	)

	poolConfig, err := pgxpool.ParseConfig(connString)
	if err != nil {
		log.Fatalf("Failed to parse config: %v", err)
	}

	// Apply pool configuration
	poolConfig.MaxConns = int32(databaseConfig.MaxOpenConns)
	poolConfig.MinConns = int32(databaseConfig.MinConns)
	poolConfig.MaxConnLifetime = databaseConfig.ConnMaxLifetime

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}

	// Verify connection works
	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("Failed to ping database: %v", err)
	}

	return &PostgresPool{pool: pool}
}

// GetPool returns the underlying connection pool
func (p *PostgresPool) GetPool() *pgxpool.Pool {
	return p.pool
}

// Close closes the connection pool
func (p *PostgresPool) Close() {
	p.pool.Close()
}
