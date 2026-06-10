package config

import (
	"testing"
	"time"
)

func TestLoadRequiresConnections(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "")
	t.Setenv("RABBITMQ_URL", "")

	_, err := Load("api")
	if err == nil {
		t.Fatal("expected error when required env vars are missing")
	}
}

func TestLoadParsesOverrides(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://demo:demo@localhost:5432/demo")
	t.Setenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	t.Setenv("PROCESSING_DELAY_SECONDS", "15")
	t.Setenv("WORKER_CONCURRENCY", "3")

	cfg, err := Load("worker")
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}

	if cfg.QueueName != "inference-requests" {
		t.Fatalf("unexpected queue name: %s", cfg.QueueName)
	}
	if cfg.ProcessingDelay != 15*time.Second {
		t.Fatalf("unexpected processing delay: %s", cfg.ProcessingDelay)
	}
	if cfg.WorkerConcurrency != 3 {
		t.Fatalf("unexpected worker concurrency: %d", cfg.WorkerConcurrency)
	}
}
