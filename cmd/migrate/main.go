package main

import (
	"context"
	"log"
	"os"

	"github.com/joho/godotenv"
	"github.com/kar1221/ietf/internal/db"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Fatal("Error loading .env file")
	}

	url, ok := os.LookupEnv("DATABASE_URL")
	if !ok || url == "" {
		log.Fatal("DATABASE_URL is unset")
	}

	ctx := context.Background()

	pool, err := db.Open(ctx, url)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	log.Print("Running migrations...")
	if err := db.Migrate(ctx, pool); err != nil {
		log.Fatal(err)
	}
}
