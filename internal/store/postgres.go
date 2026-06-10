package store

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lixueduan/keda-ai-queue-demo/internal/task"
)

var ErrNotFound = errors.New("task not found")

type Store interface {
	Create(ctx context.Context, newTask task.Task) (task.Task, error)
	Find(ctx context.Context, id string) (task.Task, error)
	MarkProcessing(ctx context.Context, id string, at time.Time) (task.Task, error)
	MarkCompleted(ctx context.Context, id string, at time.Time) (task.Task, error)
	MarkFailed(ctx context.Context, id string, message string, at time.Time) (task.Task, error)
	Close()
}

const connectMaxAttempts = 30
const connectRetryDelay = 2 * time.Second

func ConnectPostgres(ctx context.Context, dsn string) (*PostgresStore, error) {
	var lastErr error
	for attempt := 1; attempt <= connectMaxAttempts; attempt++ {
		store, err := NewPostgresStore(ctx, dsn)
		if err == nil {
			return store, nil
		}
		lastErr = err
		log.Printf("postgres not ready yet attempt=%d/%d: %v", attempt, connectMaxAttempts, err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(connectRetryDelay):
		}
	}
	return nil, fmt.Errorf("connect postgres after %d retries: %w", connectMaxAttempts, lastErr)
}

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	store := &PostgresStore{pool: pool}
	if err := store.Init(ctx); err != nil {
		pool.Close()
		return nil, err
	}

	return store, nil
}

func (store *PostgresStore) Init(ctx context.Context) error {
	_, err := store.pool.Exec(ctx, `
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    input TEXT NOT NULL,
    status TEXT NOT NULL,
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
)`)
	if err != nil {
		return fmt.Errorf("initialize task schema: %w", err)
	}
	return nil
}

func (store *PostgresStore) Close() {
	store.pool.Close()
}

func (store *PostgresStore) Create(ctx context.Context, newTask task.Task) (task.Task, error) {
	if newTask.Status == "" {
		newTask.Status = task.StatusQueued
	}
	if err := newTask.Status.Validate(); err != nil {
		return task.Task{}, fmt.Errorf("validate task status: %w", err)
	}

	row := store.pool.QueryRow(ctx, `
INSERT INTO tasks (id, input, status, error_message, created_at, updated_at, started_at, completed_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
RETURNING id, input, status, error_message, created_at, updated_at, started_at, completed_at`,
		newTask.ID,
		newTask.Input,
		newTask.Status,
		newTask.ErrorMessage,
		newTask.CreatedAt,
		newTask.UpdatedAt,
		newTask.StartedAt,
		newTask.CompletedAt,
	)

	created, err := scanTask(row)
	if err != nil {
		return task.Task{}, fmt.Errorf("create task: %w", err)
	}
	return created, nil
}

func (store *PostgresStore) Find(ctx context.Context, id string) (task.Task, error) {
	row := store.pool.QueryRow(ctx, `
SELECT id, input, status, error_message, created_at, updated_at, started_at, completed_at
FROM tasks
WHERE id = $1`, id)

	found, err := scanTask(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return task.Task{}, ErrNotFound
		}
		return task.Task{}, fmt.Errorf("find task: %w", err)
	}
	return found, nil
}

func (store *PostgresStore) MarkProcessing(ctx context.Context, id string, at time.Time) (task.Task, error) {
	row := store.pool.QueryRow(ctx, `
UPDATE tasks
SET status = $2, updated_at = $3, started_at = COALESCE(started_at, $3), error_message = ''
WHERE id = $1
RETURNING id, input, status, error_message, created_at, updated_at, started_at, completed_at`, id, task.StatusProcessing, at)
	return scanUpdatedTask(row, "mark task processing")
}

func (store *PostgresStore) MarkCompleted(ctx context.Context, id string, at time.Time) (task.Task, error) {
	row := store.pool.QueryRow(ctx, `
UPDATE tasks
SET status = $2, updated_at = $3, completed_at = $3, error_message = ''
WHERE id = $1
RETURNING id, input, status, error_message, created_at, updated_at, started_at, completed_at`, id, task.StatusCompleted, at)
	return scanUpdatedTask(row, "mark task completed")
}

func (store *PostgresStore) MarkFailed(ctx context.Context, id string, message string, at time.Time) (task.Task, error) {
	row := store.pool.QueryRow(ctx, `
UPDATE tasks
SET status = $2, error_message = $3, updated_at = $4, completed_at = $4
WHERE id = $1
RETURNING id, input, status, error_message, created_at, updated_at, started_at, completed_at`, id, task.StatusFailed, message, at)
	return scanUpdatedTask(row, "mark task failed")
}

func scanUpdatedTask(row pgx.Row, operation string) (task.Task, error) {
	updated, err := scanTask(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return task.Task{}, ErrNotFound
		}
		return task.Task{}, fmt.Errorf("%s: %w", operation, err)
	}
	return updated, nil
}

func scanTask(row pgx.Row) (task.Task, error) {
	var found task.Task
	if err := row.Scan(
		&found.ID,
		&found.Input,
		&found.Status,
		&found.ErrorMessage,
		&found.CreatedAt,
		&found.UpdatedAt,
		&found.StartedAt,
		&found.CompletedAt,
	); err != nil {
		return task.Task{}, err
	}
	return found, nil
}
