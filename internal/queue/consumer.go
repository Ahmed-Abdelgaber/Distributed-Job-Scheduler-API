package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ReceivedJob wraps a JobMessage with Ack/Nack capabilities
type ReceivedJob struct {
	JobMessage
	delivery amqp.Delivery
}

func (r *ReceivedJob) Ack() error {
	return r.delivery.Ack(false)
}

func (r *ReceivedJob) Nack(requeue bool) error {
	return r.delivery.Nack(false, requeue)
}

// ReceivedResult wraps a ResultMessage with Ack/Nack capabilities
type ReceivedResult struct {
	ResultMessage
	delivery amqp.Delivery
}

func (r *ReceivedResult) Ack() error {
	return r.delivery.Ack(false)
}

func (r *ReceivedResult) Nack(requeue bool) error {
	return r.delivery.Nack(false, requeue)
}

type ReceivedInProgress struct {
	InProgressMessage
	delivery amqp.Delivery
}

func (r *ReceivedInProgress) Ack() error {
	return r.delivery.Ack(false)
}

func (r *ReceivedInProgress) Nack(requeue bool) error {
	return r.delivery.Nack(false, requeue)
}

type ReceivedHealth struct {
	HealthCheckMessage
	delivery amqp.Delivery
}

func (r *ReceivedHealth) Ack() error {
	return r.delivery.Ack(false)
}

func (r *ReceivedHealth) Nack(requeue bool) error {
	return r.delivery.Nack(false, requeue)
}

// Consumer handles consuming messages from RabbitMQ
type Consumer struct {
	channel *amqp.Channel
}

// Close closes the consumer channel
func (c *Consumer) Close() error {
	return c.channel.Close()
}

// NewConsumer creates a new consumer
func NewConsumer(mq *RabbitMQ, prefetchCount int) (*Consumer, error) {
	ch, err := mq.Conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("failed to open channel: %w", err)
	}

	// Ensure queues exist
	_, err = ch.QueueDeclare(
		QueueJobs,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		return nil, fmt.Errorf("failed to declare jobs queue: %w", err)
	}

	_, err = ch.QueueDeclare(
		QueueResults,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		return nil, fmt.Errorf("failed to declare results queue: %w", err)
	}

	// Set QoS to ensure fair dispatch
	err = ch.Qos(
		prefetchCount, // prefetch count
		0,             // prefetch size
		false,         // global
	)
	if err != nil {
		return nil, fmt.Errorf("failed to set QoS: %w", err)
	}

	return &Consumer{
		channel: ch,
	}, nil
}

// ConsumeJobs starts consuming messages and returns a channel of ReceivedJobs
func (c *Consumer) ConsumeJobs(ctx context.Context) (<-chan ReceivedJob, error) {
	msgs, err := c.channel.Consume(
		QueueJobs, // queue
		"",        // consumer tag
		false,     // auto-ack
		false,     // exclusive
		false,     // no-local
		false,     // no-wait
		nil,       // args
	)
	if err != nil {
		return nil, fmt.Errorf("failed to register job consumer: %w", err)
	}

	out := make(chan ReceivedJob)

	go func() {
		defer close(out)
		log.Println("Started consuming jobs...")

		for {
			select {
			case <-ctx.Done():
				log.Println("Context cancelled, stopping job consumer")
				return
			case msg, ok := <-msgs:
				if !ok {
					log.Println("Job channel closed")
					return
				}

				var jobMsg JobMessage
				if err := json.Unmarshal(msg.Body, &jobMsg); err != nil {
					log.Printf("Error unmarshaling job message: %v", err)
					msg.Nack(false, false) // Dead letter it (if configured) or discard
					continue
				}

				select {
				case out <- ReceivedJob{JobMessage: jobMsg, delivery: msg}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out, nil
}

// ConsumeResults starts consuming messages and returns a channel of ReceivedResults
func (c *Consumer) ConsumeResults(ctx context.Context) (<-chan ReceivedResult, error) {
	msgs, err := c.channel.Consume(
		QueueResults, // queue
		"",           // consumer
		false,        // auto-ack
		false,        // exclusive
		false,        // no-local
		false,        // no-wait
		nil,          // args
	)
	if err != nil {
		return nil, fmt.Errorf("failed to register result consumer: %w", err)
	}

	out := make(chan ReceivedResult)

	go func() {
		defer close(out)
		log.Println("Started consuming results...")

		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgs:
				if !ok {
					return
				}

				var resultMsg ResultMessage
				if err := json.Unmarshal(msg.Body, &resultMsg); err != nil {
					log.Printf("Error unmarshaling result message: %v", err)
					msg.Nack(false, false)
					continue
				}

				select {
				case out <- ReceivedResult{ResultMessage: resultMsg, delivery: msg}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out, nil
}

func (c *Consumer) ConsumeInProgress(ctx context.Context) (<-chan ReceivedInProgress, error) {
	msgs, err := c.channel.Consume(
		QueueInProgress, // queue
		"",              // consumer
		false,           // auto-ack
		false,           // exclusive
		false,           // no-local
		false,           // no-wait
		nil,             // args
	)
	if err != nil {
		return nil, fmt.Errorf("failed to register in progress consumer: %w", err)
	}

	out := make(chan ReceivedInProgress)

	go func() {
		defer close(out)
		log.Println("Started consuming in progress...")

		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgs:
				if !ok {
					return
				}

				var inProgressMsg InProgressMessage
				if err := json.Unmarshal(msg.Body, &inProgressMsg); err != nil {
					log.Printf("Error unmarshaling in progress message: %v", err)
					msg.Nack(false, false)
					continue
				}

				select {
				case out <- ReceivedInProgress{InProgressMessage: inProgressMsg, delivery: msg}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out, nil
}

func (c *Consumer) ConsumeHealthCheck(ctx context.Context) (<-chan ReceivedHealth, error) {
	msgs, err := c.channel.Consume(
		QueueHealth, // queue
		"",          // consumer
		false,       // auto-ack
		false,       // exclusive
		false,       // no-local
		false,       // no-wait
		nil,         // args
	)
	if err != nil {
		return nil, fmt.Errorf("failed to register health consumer: %w", err)
	}

	out := make(chan ReceivedHealth)

	go func() {
		defer close(out)
		log.Println("Started consuming health...")

		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgs:
				if !ok {
					return
				}

				var healthMsg HealthCheckMessage
				if err := json.Unmarshal(msg.Body, &healthMsg); err != nil {
					log.Printf("Error unmarshaling health message: %v", err)
					msg.Nack(false, false)
					continue
				}

				select {
				case out <- ReceivedHealth{HealthCheckMessage: healthMsg, delivery: msg}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return out, nil
}
