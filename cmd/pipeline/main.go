package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/kar1221/ietf-go/internal/clients/mailarchive"
	"github.com/kar1221/ietf-go/internal/db"
	"github.com/kar1221/ietf-go/internal/logger"
	"github.com/kar1221/ietf-go/internal/network"
	"github.com/kar1221/ietf-go/internal/pipeline"
	"github.com/kar1221/ietf-go/internal/pipeline/store"
	"github.com/kar1221/ietf-go/internal/rsync"

	flag "github.com/spf13/pflag"
)

var (
	errUsage = errors.New("usage error")
	log      = logger.New("pipeline.main")
)

type command struct {
	name  string
	usage string
	run   func(context.Context, []string) error
}

var commands = []command{
	{name: "sync", usage: "sync <list> [-f | --force]", run: runSync},
}

type dependencies struct {
	store      store.MessageStore
	manifest   *pipeline.Manifest
	reconciler *pipeline.Reconciler
}

func newDependencies(pool *pgxpool.Pool, userAgent string) dependencies {
	client := mailarchive.New(userAgent)
	store := store.NewPostgresMessageStore(pool)

	return dependencies{
		store:      store,
		manifest:   pipeline.NewManifest(pool, client),
		reconciler: pipeline.NewReconciler(store, pool, client),
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, errUsage) {
			printUsage(os.Stderr)
			os.Exit(1)
		}

		log.Error("pipeline failed", "reason", err)
		os.Exit(1)
	}
}

func printUsage(out io.Writer) {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)

	_, _ = fmt.Fprintf(w,
		`Usage:
  pipeline <command> <subcommand> [arguments] [options]

Commands:
  sync
    mail <list>       	Sync emails from a specific mailing list
      [-f | --force]  	Force synchronization, even for closed, already-synced lists

    rfc <wg>          	Sync RFCs from a working group shown on the Datatracker website

    draft <wg>          Sync drafts from a working group shown on the Datatracker website
      [--latest-only] 	Sync only the latest revision of each draft

		all                 Sync everything from the above
			[-f | --force]		Same effect as the mail subcommand
`)

	_ = w.Flush()
}

func run(args []string) error {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("load .env: %w", err)
	}

	level, ok := os.LookupEnv("LOG_LEVEL")
	if !ok {
		level = "info"
	}
	logger.Setup(level)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if len(args) == 0 {
		printUsage(os.Stderr)
		return errUsage
	}

	for _, cmd := range commands {
		if cmd.name == args[0] {
			return cmd.run(ctx, args[1:])
		}
	}

	printUsage(os.Stderr)
	return fmt.Errorf("unknown usage %q: %w", args[0], errUsage)
}

func runSync(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("sync", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	fs.SetInterspersed(false)

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}

		return fmt.Errorf("sync: %w", err)
	}

	if fs.NArg() < 2 {
		return errUsage
	}

	switch strings.ToLower(fs.Arg(0)) {
	case "mail":
		return runSyncMail(ctx, args[1:])
	default:
		return errUsage
	}
}

func runSyncMail(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("mail", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	log.Info(strings.Join(args, " "))

	force := fs.BoolP("force", "f", false, "sync even for closed, already-seeded buckets")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}

		return fmt.Errorf("sync: %w", err)
	}

	if fs.NArg() != 1 {
		return errUsage
	}

	dataPath := os.Getenv("DATAPATH")
	if dataPath == "" {
		return errors.New("DATAPATH is unset")
	}

	userAgent := os.Getenv("USER_AGENT")
	if userAgent == "" {
		userAgent = network.DefaultUserAgent
	}

	return withDB(ctx, func(pool *pgxpool.Pool) error {
		mbox := rsync.NewMBox(dataPath)
		deps := newDependencies(pool, userAgent)

		syncer := pipeline.NewSyncer(mbox, pool, deps.store, deps.manifest, deps.reconciler)

		return syncer.SyncMailMessages(ctx, fs.Arg(0), *force)
	})
}

func withDB(ctx context.Context, fn func(pool *pgxpool.Pool) error) error {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is unset")
	}

	pool, err := db.Open(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()

	return fn(pool)
}
