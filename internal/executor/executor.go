package executor

// Executor interface definition
// TODO: Implement in Phase 4
import (
	"context"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

// Individual worker logic
// TODO: Implement in Phase 4
type JobExecutor interface {
	Execute(ctx context.Context, job domain.Job) error
}
