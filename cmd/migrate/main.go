package main

import (
	"context"
	"errors"
	"os"

	"github.com/joho/godotenv"
	"github.com/kar1221/ietf-go/internal/db"
	"github.com/kar1221/ietf-go/internal/logger"
)

var log = logger.New("migrate.main")

func main() {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Fatal("Cannot load .env file")
	}

	level, ok := os.LookupEnv("LOG_LEVEL")
	if !ok {
		level = "info"
	}
	logger.Setup(level)

	url := os.Getenv("DATABASE_URL")
	if url == "" {
		log.Fatal("DATABASE_URL is unset")
	}

	ctx := context.Background()

	pool, err := db.Open(ctx, url)
	if err != nil {
		log.Fatal("Migrate", "Connect to db err", err)
	}
	defer pool.Close()

	log.Info("Migrate", "Running migrations ...")
	if err := db.Migrate(ctx, pool); err != nil {
		log.Error("Migrate", err)
		os.Exit(1)
	}
}
