package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/kar1221/ietf/internal/clients/mailarchive"
	"github.com/kar1221/ietf/internal/db"
	"github.com/kar1221/ietf/internal/pipeline"
	"github.com/kar1221/ietf/internal/rsync"
)

type env struct {
	dataPath string
	pool     *pgxpool.Pool
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: pipeline <command> [args]

commands:
  manifest  <list> <bucket> [-force] refresh manifest_entries from the date index

examples:
  pipeline manifest quic 2026-11 -force
  pipeline reconcile quic 2026-11
`)
}

func main() {
	if err := godotenv.Load(); err != nil {
		log.Fatal("Error loading .env file")
	}

	url, ok := os.LookupEnv("DATABASE_URL")
	if !ok || url == "" {
		log.Fatal("DATABASE_URL is unset")
	}

	dataPath, ok := os.LookupEnv("DATAPATH")
	if !ok || dataPath == "" {
		log.Fatal("DATAPATH is unset")
	}

	ctx := context.Background()

	pool, err := db.Open(ctx, url)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	env := env{
		dataPath: dataPath,
		pool:     pool,
	}

	args := os.Args[1:]
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	if err := run(ctx, env, args); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, env env, args []string) error {
	cmd, rest := args[0], args[1:]

	switch cmd {
	case "manifest":
		return runManifest(ctx, env, rest)
	default:
		usage()
		return fmt.Errorf("pipeline: unknown command %q", cmd)
	}
}

func runSync(ctx context.Context, env env, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("sync: usage: sync <list>")
	}

	list := args[0]

	err := rsync.FetchWorkingGroup(ctx, env.dataPath, list)
	if err != nil {
		return fmt.Errorf("sync: fetch working group err: %w", err)
	}

	mbox, err := rsync.NewMBox(env.dataPath, list)
	if err != nil {
		return fmt.Errorf("sync: mbox create error: %w", err)
	}

	buckets, err := mbox.GetSyncedMboxs()
	if err != nil {
		return fmt.Errorf("sync: error get synced mbox: %w", err)
	}

	client := mailarchive.New()
	manifest := pipeline.NewManifest(env.pool, client)

	for _, b := range buckets {
		count, err := manifest.RefreshManifestBucket(ctx, list, b, false)
		if err != nil {
			return fmt.Errorf("sync: refresh manifest failed: %w", err)
		}
		log.Printf("sync: refreshed %d manifest entries\n", count)
	}

}

func runManifest(ctx context.Context, env env, args []string) error {
	f := flag.NewFlagSet("manifest", flag.ExitOnError)

	force := f.Bool("force", false, "refresh even for closed, already-seeded manifest")

	if err := f.Parse(args); err != nil {
		return err
	}

	if f.NArg() < 2 {
		return fmt.Errorf("manifest: usage: manifest <list> <bucket> [-force]")
	}

	list, bucket := f.Arg(0), f.Arg(1)

	client := mailarchive.New()
	manifest := pipeline.NewManifest(env.pool, client)

	written, err := manifest.RefreshManifestBucket(ctx, list, bucket, *force)
	if err != nil {
		return err
	}

	fmt.Printf("manifest %s/%s: %d entries written\n", list, bucket, written)

	return nil
}
