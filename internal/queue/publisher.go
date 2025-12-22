package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Queue names
const (
	QueueJobs       = "jobs"
	QueueResults    = "results"
	QueueInProgress = "in_progress"
	QueueHealth     = "health"
)

// Publisher handles publishing messages to RabbitMQ
type Publisher struct {
	channel *amqp.Channel
}

// NewPublisher creates a new publisher and declares necessary queues
func NewPublisher(mq *RabbitMQ) (*Publisher, error) {
	ch, err := mq.Conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("failed to open channel: %w", err)
	}

	// Declare queues
	queues := []string{QueueJobs, QueueResults, QueueInProgress, QueueHealth}
	for _, q := range queues {
		_, err = ch.QueueDeclare(
			q,     // name
			true,  // durable
			false, // delete when unused
			false, // exclusive
			false, // no-wait
			nil,   // arguments
		)
		if err != nil {
			return nil, fmt.Errorf("failed to declare queue %s: %w", q, err)
		}
	}

	return &Publisher{
		channel: ch,
	}, nil
}

// ... (existing PublishJob and PublishResult methods) ...

// PublishJob publishes a job to the jobs queue
func (p *Publisher) PublishJob(ctx context.Context, msg JobMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal job message: %w", err)
	}

	err = p.channel.PublishWithContext(ctx,
		"",        // exchange
		QueueJobs, // routing key
		false,     // mandatory
		false,     // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
			Timestamp:    time.Now(),
		})

	if err != nil {
		return fmt.Errorf("failed to publish job: %w", err)
	}

	log.Printf("Published job %s to queue %s", msg.JobID, QueueJobs)
	return nil
}

// PublishResult publishes a result to the results queue
func (p *Publisher) PublishResult(ctx context.Context, msg ResultMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal result message: %w", err)
	}

	err = p.channel.PublishWithContext(ctx,
		"",           // exchange
		QueueResults, // routing key
		false,        // mandatory
		false,        // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
			Timestamp:    time.Now(),
		})

	if err != nil {
		return fmt.Errorf("failed to publish result: %w", err)
	}

	log.Printf("Published result for job %s to queue %s", msg.JobID, QueueResults)
	return nil
}

func (p *Publisher) PublishInProgress(ctx context.Context, msg InProgressMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal in progress message: %w", err)
	}

	err = p.channel.PublishWithContext(ctx,
		"",              // exchange
		QueueInProgress, // routing key
		false,           // mandatory
		false,           // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
			Timestamp:    time.Now(),
		})

	if err != nil {
		return fmt.Errorf("failed to publish in progress message: %w", err)
	}

	log.Printf("Published in progress message for job %s to queue %s", msg.JobID, QueueInProgress)
	return nil
}

func (p *Publisher) PublishHealth(ctx context.Context, msg HealthCheckMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal health message: %w", err)
	}

	err = p.channel.PublishWithContext(ctx,
		"",          // exchange
		QueueHealth, // routing key
		false,       // mandatory
		false,       // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // Health checks maybe don't need persistence? But durable queue demands it? No.
			// Actually health checks are transient. But let's keep consistency.
			Body:      body,
			Timestamp: time.Now(),
		})

	if err != nil {
		return fmt.Errorf("failed to publish health message: %w", err)
	}

	// Logging every heartbeat might be noisy? Commenting out log for health
	// log.Printf("Published health message for worker %s", msg.WorkerID)
	return nil
}

// Close closes the publisher channel
func (p *Publisher) Close() error {
	return p.channel.Close()
}
