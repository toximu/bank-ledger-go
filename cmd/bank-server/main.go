package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/toximu/bank-ledger-go/internal/bank"
	"github.com/toximu/bank-ledger-go/internal/server"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	if err := run(logger); err != nil {
		logger.Error("server exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	port, portFile, err := parseArgs()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ledger := bank.NewLedger()
	addr := net.JoinHostPort("", strconv.Itoa(port))

	srv, err := server.New(addr, ledger, logger)
	if err != nil {
		return err
	}

	if portFile != "" {
		content := []byte(strconv.Itoa(srv.Port()))
		if err := os.WriteFile(portFile, content, 0o644); err != nil {
			logger.Warn("unable to store port to file", "file", portFile, "error", err)
		}
	}

	if err := srv.Serve(ctx); err != nil {
		return err
	}

	logger.Info("server stopped gracefully")
	return nil
}

func parseArgs() (port int, portFile string, err error) {
	portFlag := flag.Int("port", 2020, "TCP port to listen on (0 for ephemeral port)")
	portFileFlag := flag.String("port-file", "", "Optional path to write the bound port")
	flag.Parse()

	port = *portFlag
	portFile = *portFileFlag

	args := flag.Args()
	if len(args) > 2 {
		return 0, "", fmt.Errorf("usage: %s [port] [port-file]", os.Args[0])
	}
	if len(args) >= 1 {
		p, err := strconv.Atoi(args[0])
		if err != nil {
			return 0, "", fmt.Errorf("invalid port %q: %w", args[0], err)
		}
		port = p
	}
	if len(args) == 2 {
		portFile = args[1]
	}

	if port < 0 || port > 65535 {
		return 0, "", fmt.Errorf("port %d out of range [0..65535]", port)
	}

	return port, portFile, nil
}
