package db

import (
	"context"
	"embed"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kar1221/ietf-go/internal/logger"
)

var log = logger.New("db")

//go:embed migrations/*.sql
var migrationsFs embed.FS

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	err := createSchema(ctx, pool)
	if err != nil {
		return err
	}

	applied, err := getAppliedMigrations(ctx, pool)
	if err != nil {
		return err
	}

	available, err := getAllAvailableMigrations()
	if err != nil {
		return err
	}

	for _, version := range available {
		if slices.Contains(applied, version) {
			continue
		}

		sqlBytes, err := migrationsFs.ReadFile("migrations/" + version + ".sql")
		if err != nil {
			return fmt.Errorf("db: read %s: %w", version, err)
		}

		_, err = WithTransaction(ctx, pool, func(tx Tx) (struct{}, error) {
			if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
				return struct{}{}, fmt.Errorf("db: apply %s: %w", version, err)
			}

			if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version) VALUES ($1)", version); err != nil {
				return struct{}{}, fmt.Errorf("db: insert into schema_migrations: %w", err)
			}

			log.Info("Db", "migration applied: ", version)

			return struct{}{}, nil
		})
		if err != nil {
			return err
		}
	}

	return nil
}

func createSchema(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version     TEXT PRIMARY KEY,
			applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
		)`)
	if err != nil {
		return fmt.Errorf("db: create schema_migrations: %w", err)
	}

	return nil
}

func getAppliedMigrations(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	rows, err := pool.Query(ctx, "SELECT version FROM schema_migrations")
	if err != nil {
		return nil, fmt.Errorf("db: select from schema_migrations: %w", err)
	}

	var applied []string

	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			rows.Close()
			return nil, fmt.Errorf("db: scan schema_migrations: %w", err)
		}
		applied = append(applied, version)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate schema_migrations: %w", err)
	}

	return applied, nil
}

func getAllAvailableMigrations() ([]string, error) {
	entries, err := migrationsFs.ReadDir("migrations")
	if err != nil {
		return nil, fmt.Errorf("db: error reading migrations file: %w", err)
	}

	var out []string

	for _, entry := range entries {
		if before, ok := strings.CutSuffix(entry.Name(), ".sql"); ok {
			out = append(out, before)
		}
	}

	slices.Sort(out)

	return out, nil
}
