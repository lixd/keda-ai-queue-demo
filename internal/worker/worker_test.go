package worker

import (
	"context"
	"testing"
	"time"

	"github.com/lixueduan/keda-ai-queue-demo/internal/queue"
	"github.com/lixueduan/keda-ai-queue-demo/internal/store"
	"github.com/lixueduan/keda-ai-queue-demo/internal/task"
)

type fakeTaskStore struct {
	statuses []task.Status
	err      error
}

func (fake *fakeTaskStore) Create(context.Context, task.Task) (task.Task, error) {
	return task.Task{}, nil
}
func (fake *fakeTaskStore) Find(context.Context, string) (task.Task, error) { return task.Task{}, nil }
func (fake *fakeTaskStore) Close()                                          {}

func (fake *fakeTaskStore) MarkProcessing(_ context.Context, id string, at time.Time) (task.Task, error) {
	if fake.err != nil {
		return task.Task{}, fake.err
	}
	fake.statuses = append(fake.statuses, task.StatusProcessing)
	return task.Task{ID: id, Status: task.StatusProcessing, UpdatedAt: at}, nil
}

func (fake *fakeTaskStore) MarkCompleted(_ context.Context, id string, at time.Time) (task.Task, error) {
	if fake.err != nil {
		return task.Task{}, fake.err
	}
	fake.statuses = append(fake.statuses, task.StatusCompleted)
	return task.Task{ID: id, Status: task.StatusCompleted, UpdatedAt: at}, nil
}

func (fake *fakeTaskStore) MarkFailed(_ context.Context, id string, message string, at time.Time) (task.Task, error) {
	fake.statuses = append(fake.statuses, task.StatusFailed)
	return task.Task{ID: id, Status: task.StatusFailed, ErrorMessage: message, UpdatedAt: at}, nil
}

type fakeConsumer struct{}

func (fakeConsumer) Consume(context.Context) (<-chan queue.Delivery, error) { return nil, nil }
func (fakeConsumer) Close() error                                           { return nil }

func TestHandleMarksCompletedBeforeAck(t *testing.T) {
	store := &fakeTaskStore{}
	acked := false
	worker := New(store, fakeConsumer{}, time.Millisecond)
	worker.sleep = func(context.Context, time.Duration) error { return nil }

	worker.handle(context.Background(), queue.Delivery{
		TaskID: "task-1",
		Ack: func() error {
			acked = true
			return nil
		},
		Nack: func(bool) error { return nil },
	})

	if !acked {
		t.Fatal("expected message to be acked")
	}
	if len(store.statuses) != 2 || store.statuses[0] != task.StatusProcessing || store.statuses[1] != task.StatusCompleted {
		t.Fatalf("unexpected statuses: %#v", store.statuses)
	}
}

func TestHandleNacksWhenProcessingMarkFails(t *testing.T) {
	store := &fakeTaskStore{err: store.ErrNotFound}
	nacked := false
	worker := New(store, fakeConsumer{}, time.Millisecond)
	worker.sleep = func(context.Context, time.Duration) error { return nil }

	worker.handle(context.Background(), queue.Delivery{
		TaskID: "task-1",
		Ack:    func() error { return nil },
		Nack: func(requeue bool) error {
			nacked = requeue
			return nil
		},
	})

	if !nacked {
		t.Fatal("expected message to be nacked with requeue")
	}
}
