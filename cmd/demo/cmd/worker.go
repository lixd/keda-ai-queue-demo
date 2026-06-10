package cmd

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
	"github.com/lixueduan/keda-ai-queue-demo/internal/config"
	"github.com/lixueduan/keda-ai-queue-demo/internal/queue"
	"github.com/lixueduan/keda-ai-queue-demo/internal/store"
	"github.com/lixueduan/keda-ai-queue-demo/internal/worker"
)

var workerCmd = &cobra.Command{
	Use:   "worker",
	Short: "Start the worker",
	Long:  "Start the worker that consumes tasks from RabbitMQ, simulates AI inference, and updates task status.",
	RunE:  runWorker,
}

func init() {
	rootCmd.AddCommand(workerCmd)
}

func runWorker(_ *cobra.Command, _ []string) error {
	cfg, err := config.Load("worker")
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	taskStore, err := store.ConnectPostgres(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer taskStore.Close()

	rabbit, err := queue.ConnectRabbitMQ(ctx, cfg.RabbitMQURL, cfg.QueueName)
	if err != nil {
		return err
	}
	defer rabbit.Close()

	log.Printf("worker starting, queue=%s delay=%s", cfg.QueueName, cfg.ProcessingDelay)
	return worker.New(taskStore, rabbit, cfg.ProcessingDelay).Run(ctx)
}
