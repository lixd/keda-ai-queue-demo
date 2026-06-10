package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

var rootCmd = &cobra.Command{
	Use:   "demo",
	Short: "KEDA RabbitMQ queue-driven autoscaling demo",
	Long:  "A minimal async AI task demo showing KEDA scaling workers from RabbitMQ queue depth.",
}

func Execute() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
