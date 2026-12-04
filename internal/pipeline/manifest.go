// Package pipeline mirrors the ietf documents and mails to the local database
package pipeline

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kar1221/ietf-go/internal/clients/mailarchive"
	"github.com/kar1221/ietf-go/internal/db"
)

type DateIndexFetcher interface {
	FetchDateIndexByBucket(ctx context.Context, list, bucket string) (mailarchive.DateIndexResult, error)
}

type Manifest struct {
	pool    *pgxpool.Pool
	fetcher DateIndexFetcher
}

var months = map[string]int{
	"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
	"jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}

func monthOf(dateStr string) int {
	return months[strings.ToLower(dateStr[:3])]
}

func NewManifest(pool *pgxpool.Pool, fetcher DateIndexFetcher) *Manifest {
	return &Manifest{
		pool:    pool,
		fetcher: fetcher,
	}
}

// RefreshManifestBucket re-scrapes the date index for one bucket and
// rewrites its manifest_entries rows. Returns how many rows were written.
func (m *Manifest) RefreshManifestBucket(ctx context.Context, list, bucket string, force bool) (int, error) {
	hasBucket, err := m.manifestHasBucket(ctx, list, bucket)
	if err != nil {
		return 0, fmt.Errorf("pipeline: refresh manifest %s/%s: has bucket: %w", list, bucket, err)
	}

	shouldRefresh := force || !IsClosed(bucket) || !hasBucket
	if !shouldRefresh {
		return 0, nil
	}

	page, err := m.fetcher.FetchDateIndexByBucket(ctx, list, bucket)
	if err != nil {
		return 0, err
	}

	entries := page.Entry

	if page.DidRedirect {
		kept := make([]mailarchive.IndexEntry, 0, len(entries))

		for _, e := range entries {
			year := e.Date[len(e.Date)-4:]
			month := fmt.Sprintf("%02d", monthOf(e.Date))

			if year+"-"+month == bucket {
				kept = append(kept, e)
			}
		}

		entries = kept
	}

	type row struct {
		hash      string
		entryAt   time.Time
		fetchedAt time.Time
	}

	rows := make([]row, 0, len(entries))

	for _, e := range entries {
		if e.Hash == "" {
			continue
		}

		year := e.Date[len(e.Date)-4:]
		month := monthOf(e.Date)

		rows = append(rows, row{
			hash:      e.Hash,
			entryAt:   time.Date(parseYear(year), time.Month(month), 1, 0, 0, 0, 0, time.UTC),
			fetchedAt: time.Now(),
		})
	}

	_, err = db.WithTransaction(ctx, m.pool, func(tx db.Tx) (struct{}, error) {
		_, err := tx.Exec(ctx, `DELETE FROM manifest_entries WHERE list = $1 AND bucket = $2`, list, bucket)
		if err != nil {
			return struct{}{}, fmt.Errorf("pipeline: refresh manifest %s/%s: clear: %w", list, bucket, err)
		}

		for _, r := range rows {
			_, err := tx.Exec(ctx, `INSERT INTO manifest_entries (list, bucket, hash, fetched_at, entry_date)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (list, hash) DO UPDATE SET
				bucket = EXCLUDED.bucket,
				entry_date = EXCLUDED.entry_date,
				fetched_at = EXCLUDED.fetched_at`,
				list, bucket, r.hash, r.fetchedAt, r.entryAt)
			if err != nil {
				return struct{}{}, fmt.Errorf("pipeline: refresh manifest %s/%s: upsert: %s: %w", list, bucket, r.hash, err)
			}
		}

		return struct{}{}, nil
	})
	if err != nil {
		return 0, err
	}

	return len(rows), nil
}

func (m *Manifest) HashesForBucket(ctx context.Context, list, bucket string) (map[string]struct{}, error) {
	rows, err := m.pool.Query(ctx, `
		SELECT hash FROM manifest_entries
		WHERE list = $1 AND bucket = $2`, list, bucket)
	if err != nil {
		return nil, fmt.Errorf("pipeline: manifest hashes %s/%s: query: %w", list, bucket, err)
	}
	defer rows.Close()

	out := make(map[string]struct{})

	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			return nil, fmt.Errorf("pipeline: manifest hashes %s/%s: scan: %w", list, bucket, err)
		}
		out[hash] = struct{}{}
	}

	return out, rows.Err()
}

func (m *Manifest) Buckets(ctx context.Context, list string) ([]string, error) {
	rows, err := m.pool.Query(ctx, `
		SELECT DISTINCT bucket FROM manifest_entries WHERE list = $1`, list)
	if err != nil {
		return nil, fmt.Errorf("pipeline: manifest buckets %s: query: %w", list, err)
	}
	defer rows.Close()

	var out []string

	for rows.Next() {
		var bucket string
		if err := rows.Scan(&bucket); err != nil {
			return nil, fmt.Errorf("pipeline: manifest buckets %s: scan: %w", list, err)
		}
		out = append(out, bucket)
	}

	return out, rows.Err()
}

func (m *Manifest) manifestHasBucket(ctx context.Context, list, bucket string) (bool, error) {
	var count int

	err := m.pool.QueryRow(ctx, `
		SELECT COUNT(*)::int as count FROM manifest_entries
		WHERE list = $1 AND bucket = $2`, list, bucket).Scan(&count)
	if err != nil {
		return false, err
	}

	return count > 0, nil
}

func IsClosed(bucket string) bool {
	parts := strings.Split(bucket, "-")
	if len(parts) < 2 {
		return true
	}

	year, yerr := strconv.Atoi(parts[0])
	month, merr := strconv.Atoi(parts[1])

	if yerr != nil || merr != nil {
		return true
	}

	now := time.Now()

	return year < now.Year() || (year == now.Year() && month < int(now.Month()))
}

func parseYear(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0
	}

	return n
}
