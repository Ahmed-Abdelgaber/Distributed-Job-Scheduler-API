package worker

import (
	"context"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/domain"
	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/queue"
)

type JobDispatcher interface {
	Start(ctx context.Context) (<-chan domain.Job, error)
}

// Users prompt: "the consumer shouldn't woory about the retry mechanism... a results handler who will pool the result channel and decide"
// This implies the Worker DOES produce a result.

// Let's modify the Dispatcher to return a channel of a wrapper type, OR
// let's update the worker to accept the ReceivedJob (as an interface perhaps).

// For now, I'll stick to replacing the file content with the new struct structure.
// Implementation detail: The Start method receives messages from consumer,
// converts payload to domain.Job, and sends to worker.
// The Ack/Nack is tricky without changing Worker.Start signature.

// Let's implement it such that it returns <-chan queue.ReceivedJob
// checking line 32 of cmd/worker/main.go: `jobs := dispatcher.Start(ctx)`
// checking line 32 of internal/worker/worker.go: `jobs <-chan domain.Job`

// We MUST change one of them.
// I will implement RabbitMQDispatcher to return `<-chan *queue.ReceivedJob`.
// Then I will update Worker to accept that.

type RabbitMQDispatcher struct {
	consumer *queue.Consumer
}

func NewRabbitMQDispatcher(consumer *queue.Consumer) *RabbitMQDispatcher {
	return &RabbitMQDispatcher{
		consumer: consumer,
	}
}

func (d *RabbitMQDispatcher) Start(ctx context.Context) (<-chan queue.ReceivedJob, error) {
	return d.consumer.ConsumeJobs(ctx)
}
