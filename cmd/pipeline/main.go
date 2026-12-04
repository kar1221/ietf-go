package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/kar1221/ietf-go/internal/clients/mailarchive"
	"github.com/kar1221/ietf-go/internal/db"
	"github.com/kar1221/ietf-go/internal/logger"
	"github.com/kar1221/ietf-go/internal/pipeline"
	"github.com/kar1221/ietf-go/internal/pipeline/store"
	"github.com/kar1221/ietf-go/internal/rsync"
)

var (
	errUsage = errors.New("usage error")
	log      = logger.New("pipeline.main")
)

type env struct {
	dataPath string
	pool     *pgxpool.Pool
}

type deps struct {
	store      store.MessageStore
	client     *mailarchive.Client
	manifest   *pipeline.Manifest
	reconciler *pipeline.Reconciler
}

func newDeps(e env) deps {
	client := mailarchive.New()
	st := store.NewPostgresMessageStore(e.pool)
	return deps{
		store:      st,
		manifest:   pipeline.NewManifest(e.pool, client),
		reconciler: pipeline.NewReconciler(st, e.pool, client),
		client:     client,
	}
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
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Fatal("Pipeline", "Error loading .env file")
		os.Exit(1)
	}

	logger.Setup()

	url, ok := os.LookupEnv("DATABASE_URL")
	if !ok || url == "" {
		log.Fatal("Pipeline", "DATABASE_URL is unset")
	}

	dataPath, ok := os.LookupEnv("DATAPATH")
	if !ok || dataPath == "" {
		log.Fatal("Pipeline", "DATAPATH is unset")
	}

	ctx := context.Background()

	pool, err := db.Open(ctx, url)
	if err != nil {
		log.Fatal("Pipeline", err)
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
		if errors.Is(err, errUsage) {
			usage()
			os.Exit(2)
		}
		log.Fatal("Pipeline", err)
	}
}

func run(ctx context.Context, env env, args []string) error {
	cmd, rest := args[0], args[1:]

	switch cmd {
	case "sync":
		return runSync(ctx, env, rest)
	default:
		usage()
		return fmt.Errorf("pipeline: unknown command %q", cmd)
	}
}

func runSync(ctx context.Context, env env, args []string) error {
	f := flag.NewFlagSet("sync", flag.ExitOnError)

	force := f.Bool("force", false, "sync even for closed, already-seeded bucket")

	if err := f.Parse(args); err != nil {
		log.Debug(strings.Join(args, " "))
		return err
	}

	if f.NArg() < 1 {
		return fmt.Errorf("sync <list> [-force]: %w", errUsage)
	}

	list := f.Arg(0)

	log.Info("Syncing", "list", list, "force", *force)

	mbox := rsync.NewMBox(env.dataPath)

	if err := mbox.FetchWorkingGroup(ctx, list); err != nil {
		return err
	}

	d := newDeps(env)
	syncer := pipeline.NewSyncer(mbox, d.client, env.pool, d.store, d.manifest, d.reconciler)

	err := syncer.Run(ctx, list, *force)

	return err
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

	_, err := manifest.RefreshManifestBucket(ctx, list, bucket, *force)
	if err != nil {
		return err
	}

	return nil
}
