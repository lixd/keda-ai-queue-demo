package queue

import (
	"context"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const connectMaxAttempts = 30
const connectRetryDelay = 2 * time.Second

func ConnectRabbitMQ(ctx context.Context, url string, queueName string) (*RabbitMQ, error) {
	var lastErr error
	for attempt := 1; attempt <= connectMaxAttempts; attempt++ {
		rabbit, err := NewRabbitMQ(url, queueName)
		if err == nil {
			return rabbit, nil
		}
		lastErr = err
		log.Printf("rabbitmq not ready yet attempt=%d/%d: %v", attempt, connectMaxAttempts, err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(connectRetryDelay):
		}
	}
	return nil, fmt.Errorf("connect rabbitmq after %d retries: %w", connectMaxAttempts, lastErr)
}

type Delivery struct {
	TaskID string
	Ack    func() error
	Nack   func(requeue bool) error
}

type Publisher interface {
	PublishTask(ctx context.Context, taskID string) error
	Close() error
}

type Consumer interface {
	Consume(ctx context.Context) (<-chan Delivery, error)
	Close() error
}

type RabbitMQ struct {
	connection *amqp.Connection
	channel    *amqp.Channel
	queueName  string
}

func NewRabbitMQ(url string, queueName string) (*RabbitMQ, error) {
	connection, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("connect rabbitmq: %w", err)
	}

	channel, err := connection.Channel()
	if err != nil {
		connection.Close()
		return nil, fmt.Errorf("open rabbitmq channel: %w", err)
	}

	client := &RabbitMQ{connection: connection, channel: channel, queueName: queueName}
	if err := client.declareQueue(); err != nil {
		client.Close()
		return nil, err
	}

	return client, nil
}

func (client *RabbitMQ) PublishTask(ctx context.Context, taskID string) error {
	if taskID == "" {
		return fmt.Errorf("task ID is required")
	}

	message := amqp.Publishing{
		ContentType:  "text/plain",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         []byte(taskID),
	}

	if err := client.channel.PublishWithContext(ctx, "", client.queueName, false, false, message); err != nil {
		return fmt.Errorf("publish task message: %w", err)
	}
	return nil
}

func (client *RabbitMQ) Consume(ctx context.Context) (<-chan Delivery, error) {
	rawDeliveries, err := client.channel.ConsumeWithContext(ctx, client.queueName, "", false, false, false, false, nil)
	if err != nil {
		return nil, fmt.Errorf("consume task messages: %w", err)
	}

	deliveries := make(chan Delivery)
	go func() {
		defer close(deliveries)
		for raw := range rawDeliveries {
			rawDelivery := raw
			delivery := Delivery{
				TaskID: string(rawDelivery.Body),
				Ack: func() error {
					return rawDelivery.Ack(false)
				},
				Nack: func(requeue bool) error {
					return rawDelivery.Nack(false, requeue)
				},
			}

			select {
			case <-ctx.Done():
				_ = rawDelivery.Nack(false, true)
				return
			case deliveries <- delivery:
			}
		}
	}()

	return deliveries, nil
}

func (client *RabbitMQ) Close() error {
	if client.channel != nil {
		_ = client.channel.Close()
	}
	if client.connection != nil {
		return client.connection.Close()
	}
	return nil
}

func (client *RabbitMQ) declareQueue() error {
	_, err := client.channel.QueueDeclare(client.queueName, true, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("declare queue %q: %w", client.queueName, err)
	}
	return nil
}
