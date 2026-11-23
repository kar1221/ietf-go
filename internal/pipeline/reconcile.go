package pipeline

import (
	"context"
	"log"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kar1221/ietf/internal/clients/mailarchive"
	"github.com/kar1221/ietf/internal/pipeline/store"
)

type MessageFetcher interface {
	FetchMailMessageByHash(ctx context.Context, list, hash string) (mailarchive.MailMessage, error)
}

type ReconcileReport struct {
	Bucket  string
	Missing int
	Fetched int
}

type Reconciler struct {
	messageStore store.MessageStore
	pool         *pgxpool.Pool
	client       MessageFetcher
}

func NewReconciler(store store.MessageStore, pool *pgxpool.Pool, fetcher MessageFetcher) *Reconciler {
	return &Reconciler{
		messageStore: store,
		pool:         pool,
		client:       fetcher,
	}
}

func (r *Reconciler) ReconcileBucket(ctx context.Context, list, bucket string) (ReconcileReport, error) {
	missingHashes, err := r.GetMissingHash(ctx, list, bucket)
	if err != nil {
		return ReconcileReport{}, err
	}

	if len(missingHashes) == 0 {
		return ReconcileReport{Bucket: bucket, Missing: 0, Fetched: 0}, nil
	}

	results := make([]mailarchive.MailMessage, len(missingHashes))
	fetched := make([]bool, len(missingHashes))

	var waitGroup sync.WaitGroup
	gate := make(chan struct{}, 20)

	for i, h := range missingHashes {
		waitGroup.Go(func() {
			gate <- struct{}{}
			defer func() { <-gate }()

			msg, err := r.client.FetchMailMessageByHash(ctx, list, h)
			if err != nil {
				log.Printf("reconcile: gap fetch %s failed: %v", h, err)
				return
			}

			results[i] = msg
			fetched[i] = true
		})
	}

	waitGroup.Wait()

	messages := make([]mailarchive.MailMessage, 0, len(results))

	for i := range results {
		if fetched[i] {
			messages = append(messages, results[i])
		}
	}

	count := len(messages)
	failed := len(missingHashes) - count

	for _, chunk := range chunked(messages, 25) {
		if _, err := r.messageStore.UpsertMany(ctx, list, bucket, chunk); err != nil {
			return ReconcileReport{}, err
		}
	}

	return ReconcileReport{Bucket: bucket, Missing: failed, Fetched: count}, nil
}

func (r *Reconciler) GetMissingHash(ctx context.Context, list, bucket string) ([]string, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT m.hash FROM manifest_entries m
		WHERE m.list = $1 AND m.bucket = $2
		AND NOT EXISTS (SELECT 1 FROM messages s
					WHERE s.list = $1 AND s.bucket = $2 AND s.hash = m.hash)`,
		list, bucket)

	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []string

	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			return nil, err
		}

		result = append(result, hash)
	}

	return result, rows.Err()
}

func chunked[T any](arr []T, size int) [][]T {
	var out [][]T

	for i := 0; i < len(arr); i += size {
		end := min(i+size, len(arr))

		out = append(out, arr[i:end])
	}

	return out
}
