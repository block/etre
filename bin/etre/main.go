// Copyright 2017-2020, Square, Inc.

package main

import (
	"flag"
	"log/slog"
	"os"

	"github.com/square/etre/app"
	"github.com/square/etre/server"
)

var configFile string

func init() {
	flag.StringVar(&configFile, "config", "", "Config file")
}

func main() {
	flag.Parse()
	s := server.NewServer(app.Defaults())
	if err := s.Boot(configFile); err != nil {
		slog.Error("Error starting", "error", err)
		os.Exit(1)
	}
	if err := s.Run(); err != nil {
		slog.Error("Error running", "error", err)
		os.Exit(1)
	}
	slog.Info("Etre has stopped")
}
