package cmd

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/lixueduan/keda-ai-queue-demo/internal/api"
	"github.com/lixueduan/keda-ai-queue-demo/internal/config"
	"github.com/lixueduan/keda-ai-queue-demo/internal/queue"
	"github.com/lixueduan/keda-ai-queue-demo/internal/store"
)

var apiCmd = &cobra.Command{
	Use:   "api",
	Short: "Start the API server",
	Long:  "Start the HTTP API server that accepts tasks, stores them in PostgreSQL, and publishes to RabbitMQ.",
	RunE:  runAPI,
}

func init() {
	rootCmd.AddCommand(apiCmd)
}

func runAPI(_ *cobra.Command, _ []string) error {
	cfg, err := config.Load("api")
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

	server := &http.Server{
		Addr:              cfg.HTTPAddress,
		Handler:           api.NewServer(taskStore, rabbit).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("api listening on %s", cfg.HTTPAddress)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return server.Shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}
