package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/lixueduan/keda-ai-queue-demo/internal/queue"
	"github.com/lixueduan/keda-ai-queue-demo/internal/store"
	"github.com/lixueduan/keda-ai-queue-demo/internal/task"
)

type Server struct {
	store     store.Store
	publisher queue.Publisher
	now       func() time.Time
}

type createTaskRequest struct {
	Input string `json:"input"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func NewServer(taskStore store.Store, publisher queue.Publisher) *Server {
	return &Server{store: taskStore, publisher: publisher, now: func() time.Time { return time.Now().UTC() }}
}

func (server *Server) Handler() http.Handler {
	router := chi.NewRouter()
	router.Get("/healthz", server.health)
	router.Post("/tasks", server.createTask)
	router.Get("/tasks/{id}", server.getTask)
	return router
}

func (server *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (server *Server) createTask(w http.ResponseWriter, r *http.Request) {
	var request createTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON request body")
		return
	}
	if request.Input == "" {
		writeError(w, http.StatusBadRequest, "input is required")
		return
	}

	now := server.now()
	newTask := task.Task{
		ID:        uuid.NewString(),
		Input:     request.Input,
		Status:    task.StatusQueued,
		CreatedAt: now,
		UpdatedAt: now,
	}

	created, err := server.store.Create(r.Context(), newTask)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create task")
		return
	}

	if err := server.publisher.PublishTask(r.Context(), created.ID); err != nil {
		message := fmt.Sprintf("publish task: %v", err)
		_, markErr := server.store.MarkFailed(contextWithoutCancel(r.Context()), created.ID, message, server.now())
		if markErr != nil {
			message = fmt.Sprintf("%s; mark failed: %v", message, markErr)
		}
		writeError(w, http.StatusInternalServerError, message)
		return
	}

	writeJSON(w, http.StatusAccepted, created)
}

func (server *Server) getTask(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	found, err := server.store.Find(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "task not found")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to find task")
		return
	}

	writeJSON(w, http.StatusOK, found)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{Error: message})
}

func contextWithoutCancel(ctx context.Context) context.Context {
	return context.WithoutCancel(ctx)
}
