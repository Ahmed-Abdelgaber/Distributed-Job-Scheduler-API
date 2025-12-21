package queue

import (
	"fmt"
	"log"

	"github.com/mr-gaber/Distributed-Job-Scheduler-API/internal/config"
	amqp "github.com/rabbitmq/amqp091-go"
)

// RabbitMQ holds the connection to the message broker
type RabbitMQ struct {
	Conn *amqp.Connection
}

// NewRabbitMQ establishes a connection to RabbitMQ
func NewRabbitMQ() (*RabbitMQ, error) {
	cfg := config.LoadRabbitMQConfig()

	connString := fmt.Sprintf("amqp://%s:%s@%s:%s/",
		cfg.User,
		cfg.Password,
		cfg.Host,
		cfg.Port,
	)

	conn, err := amqp.Dial(connString)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to RabbitMQ: %w", err)
	}

	log.Println("Connected to RabbitMQ")

	return &RabbitMQ{
		Conn: conn,
	}, nil
}

// Close closes the RabbitMQ connection
func (r *RabbitMQ) Close() error {
	if r.Conn != nil {
		return r.Conn.Close()
	}
	return nil
}
