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

	// Declare jobs queue
	_, err = ch.QueueDeclare(
		QueueJobs, // name
		true,      // durable
		false,     // delete when unused
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
	if err != nil {
		return nil, fmt.Errorf("failed to declare jobs queue: %w", err)
	}

	// Declare results queue
	_, err = ch.QueueDeclare(
		QueueResults, // name
		true,         // durable
		false,        // delete when unused
		false,        // exclusive
		false,        // no-wait
		nil,          // arguments
	)
	if err != nil {
		return nil, fmt.Errorf("failed to declare results queue: %w", err)
	}

	// Declare in_progress queue
	_, err = ch.QueueDeclare(
		QueueInProgress, // name
		true,            // durable
		false,           // delete when unused
		false,           // exclusive
		false,           // no-wait
		nil,             // arguments
	)
	if err != nil {
		return nil, fmt.Errorf("failed to declare in_progress queue: %w", err)
	}

	return &Publisher{
		channel: ch,
	}, nil
}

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

// Close closes the publisher channel
func (p *Publisher) Close() error {
	return p.channel.Close()
}
