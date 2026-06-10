package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lixueduan/keda-ai-queue-demo/internal/store"
	"github.com/lixueduan/keda-ai-queue-demo/internal/task"
)

type fakeStore struct {
	tasks      map[string]task.Task
	failedTask task.Task
}

func newFakeStore() *fakeStore {
	return &fakeStore{tasks: map[string]task.Task{}}
}

func (fake *fakeStore) Create(_ context.Context, newTask task.Task) (task.Task, error) {
	fake.tasks[newTask.ID] = newTask
	return newTask, nil
}

func (fake *fakeStore) Find(_ context.Context, id string) (task.Task, error) {
	found, ok := fake.tasks[id]
	if !ok {
		return task.Task{}, store.ErrNotFound
	}
	return found, nil
}

func (fake *fakeStore) MarkProcessing(_ context.Context, id string, at time.Time) (task.Task, error) {
	return task.Task{}, nil
}

func (fake *fakeStore) MarkCompleted(_ context.Context, id string, at time.Time) (task.Task, error) {
	return task.Task{}, nil
}

func (fake *fakeStore) MarkFailed(_ context.Context, id string, message string, at time.Time) (task.Task, error) {
	found, ok := fake.tasks[id]
	if !ok {
		return task.Task{}, store.ErrNotFound
	}
	failed := task.Task{ID: found.ID, Input: found.Input, Status: task.StatusFailed, ErrorMessage: message, CreatedAt: found.CreatedAt, UpdatedAt: at}
	fake.tasks[id] = failed
	fake.failedTask = failed
	return failed, nil
}

func (fake *fakeStore) Close() {}

type fakePublisher struct {
	published []string
	err       error
}

func (fake *fakePublisher) PublishTask(_ context.Context, taskID string) error {
	if fake.err != nil {
		return fake.err
	}
	fake.published = append(fake.published, taskID)
	return nil
}

func (fake *fakePublisher) Close() error { return nil }

func TestCreateTaskPublishesTaskID(t *testing.T) {
	store := newFakeStore()
	publisher := &fakePublisher{}
	server := NewServer(store, publisher)

	request := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"input":"draw a cat"}`))
	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusAccepted {
		t.Fatalf("unexpected status: %d", response.Code)
	}
	if len(publisher.published) != 1 {
		t.Fatalf("expected one published task, got %d", len(publisher.published))
	}
}

func TestCreateTaskMarksFailedWhenPublishFails(t *testing.T) {
	store := newFakeStore()
	publisher := &fakePublisher{err: errors.New("rabbitmq unavailable")}
	server := NewServer(store, publisher)

	request := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"input":"draw a cat"}`))
	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("unexpected status: %d", response.Code)
	}
	if store.failedTask.Status != task.StatusFailed {
		t.Fatalf("expected task to be failed, got %q", store.failedTask.Status)
	}
}

func TestGetMissingTaskReturnsNotFound(t *testing.T) {
	server := NewServer(newFakeStore(), &fakePublisher{})

	request := httptest.NewRequest(http.MethodGet, "/tasks/missing", nil)
	response := httptest.NewRecorder()

	server.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusNotFound {
		t.Fatalf("unexpected status: %d", response.Code)
	}
}
