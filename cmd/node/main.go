package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/ai-builder/node/internal/platform"
)

var (
	buildVersion = "dev"
	buildChannel = "dev"
	buildCommit  = ""
	buildTime    = ""
)

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "--version" || os.Args[1] == "-v") {
		fmt.Printf("ai-builder-node %s (channel=%s commit=%s built=%s)\n", buildVersion, buildChannel, buildCommit, buildTime)
		return
	}
	if err := run(); err != nil {
		slog.Error("node stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	name := strings.ToLower(filepath.Base(os.Args[0]))
	if name == "aib" || name == "aib.exe" {
		return platform.RunAIB(context.Background(), os.Args[1:], os.Stdin, os.Stdout)
	}
	if len(os.Args) > 1 && os.Args[1] == "aib" {
		return platform.RunAIB(context.Background(), os.Args[2:], os.Stdin, os.Stdout)
	}
	configPath := os.Getenv("AI_BUILDER_NODE_CONFIG")
	statePath := os.Getenv("AI_BUILDER_NODE_STATE")
	if configPath == "" || statePath == "" {
		return fmt.Errorf("set AI_BUILDER_NODE_CONFIG and AI_BUILDER_NODE_STATE to separate local JSON configuration/private state paths")
	}
	cfg, err := platform.LoadConfig(configPath)
	if err != nil {
		return err
	}
	platform.BuildVersion, platform.BuildChannel = buildVersion, buildChannel
	platform.BuildCommit, platform.BuildTime = buildCommit, buildTime
	if err := platform.CleanNodeUpdateBackup(); err != nil {
		slog.Warn("clean previous Node executable", "error", err)
	}
	node, err := platform.NewRuntime(cfg, statePath)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return node.Run(ctx)
}
