package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Mode              string
	HTTPAddress       string
	PostgresDSN       string
	RabbitMQURL       string
	QueueName         string
	ProcessingDelay   time.Duration
	WorkerConcurrency int
}

func Load(mode string) (Config, error) {
	cfg := Config{
		Mode:              mode,
		HTTPAddress:       getenv("HTTP_ADDRESS", ":8080"),
		PostgresDSN:       os.Getenv("POSTGRES_DSN"),
		RabbitMQURL:       os.Getenv("RABBITMQ_URL"),
		QueueName:         getenv("QUEUE_NAME", "inference-requests"),
		ProcessingDelay:   10 * time.Second,
		WorkerConcurrency: 1,
	}

	if value := os.Getenv("PROCESSING_DELAY_SECONDS"); value != "" {
		seconds, err := strconv.Atoi(value)
		if err != nil || seconds <= 0 {
			return Config{}, fmt.Errorf("invalid PROCESSING_DELAY_SECONDS: %q", value)
		}
		cfg.ProcessingDelay = time.Duration(seconds) * time.Second
	}

	if value := os.Getenv("WORKER_CONCURRENCY"); value != "" {
		count, err := strconv.Atoi(value)
		if err != nil || count <= 0 {
			return Config{}, fmt.Errorf("invalid WORKER_CONCURRENCY: %q", value)
		}
		cfg.WorkerConcurrency = count
	}

	if cfg.PostgresDSN == "" {
		return Config{}, fmt.Errorf("POSTGRES_DSN is required")
	}
	if cfg.RabbitMQURL == "" {
		return Config{}, fmt.Errorf("RABBITMQ_URL is required")
	}
	if mode == "api" && cfg.HTTPAddress == "" {
		return Config{}, fmt.Errorf("HTTP_ADDRESS is required for api mode")
	}

	return cfg, nil
}

func getenv(key string, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}
