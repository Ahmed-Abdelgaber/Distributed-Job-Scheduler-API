package executor

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
)

// Webhook job executor
// TODO: Implement in Phase 5

var ErrWebhookExecution = errors.New("failed to execute webhook job")

type WebhookJobExecutor struct {
}

func NewWebhookJobExecutor() *WebhookJobExecutor {
	return &WebhookJobExecutor{}
}

func (w *WebhookJobExecutor) Execute(ctx context.Context, job domain.Job) error {
	willSuccess := rand.IntN(100) + 1
	willPanic := rand.IntN(100) + 1
	// willStall := rand.IntN(100) + 1
	executionTime := time.Duration(rand.IntN(5)) * time.Second

	time.Sleep(executionTime)

	if willSuccess >= 1 && willSuccess <= 10 {
		return ErrWebhookExecution
	}
	if willPanic >= 11 && willPanic <= 20 {
		panic("webhook panic")
	}
	// if willStall >= 21 && willStall <= 30 {
	// 	time.Sleep(time.Second * 45)
	// }
	return nil
}
