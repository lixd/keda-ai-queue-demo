package worker

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/lixueduan/keda-ai-queue-demo/internal/queue"
	"github.com/lixueduan/keda-ai-queue-demo/internal/store"
)

type Worker struct {
	store           store.Store
	consumer        queue.Consumer
	processingDelay time.Duration
	now             func() time.Time
	sleep           func(context.Context, time.Duration) error
}

func New(taskStore store.Store, consumer queue.Consumer, processingDelay time.Duration) *Worker {
	return &Worker{
		store:           taskStore,
		consumer:        consumer,
		processingDelay: processingDelay,
		now:             func() time.Time { return time.Now().UTC() },
		sleep:           sleep,
	}
}

func (worker *Worker) Run(ctx context.Context) error {
	deliveries, err := worker.consumer.Consume(ctx)
	if err != nil {
		return fmt.Errorf("consume tasks: %w", err)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case delivery, ok := <-deliveries:
			if !ok {
				return nil
			}
			worker.handle(ctx, delivery)
		}
	}
}

func (worker *Worker) handle(ctx context.Context, delivery queue.Delivery) {
	log.Printf("received task_id=%s", delivery.TaskID)
	if _, err := worker.store.MarkProcessing(ctx, delivery.TaskID, worker.now()); err != nil {
		log.Printf("mark task processing task_id=%s: %v", delivery.TaskID, err)
		_ = delivery.Nack(true)
		return
	}

	log.Printf("processing task_id=%s delay=%s", delivery.TaskID, worker.processingDelay)
	if err := worker.sleep(ctx, worker.processingDelay); err != nil {
		message := fmt.Sprintf("simulate processing: %v", err)
		_, _ = worker.store.MarkFailed(context.WithoutCancel(ctx), delivery.TaskID, message, worker.now())
		_ = delivery.Nack(false)
		return
	}

	if _, err := worker.store.MarkCompleted(ctx, delivery.TaskID, worker.now()); err != nil {
		log.Printf("mark task completed task_id=%s: %v", delivery.TaskID, err)
		_, _ = worker.store.MarkFailed(context.WithoutCancel(ctx), delivery.TaskID, err.Error(), worker.now())
		_ = delivery.Nack(true)
		return
	}

	if err := delivery.Ack(); err != nil {
		log.Printf("ack task task_id=%s: %v", delivery.TaskID, err)
		return
	}
	log.Printf("completed task_id=%s", delivery.TaskID)
}

func sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
