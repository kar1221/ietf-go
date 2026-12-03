package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kar1221/ietf-go/internal/clients/mailarchive"
	"github.com/kar1221/ietf-go/internal/logger"
	"github.com/kar1221/ietf-go/internal/pipeline/store"
)

var log = logger.New("pipeline")

type MessageFetcher interface {
	FetchMailMessageByHash(ctx context.Context, list, hash string) (mailarchive.MailMessage, error)
}

type ReconcileReport struct {
	Bucket  string
	Gaps    int
	Fetched int
	Errored int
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
	log.Debug(fmt.Sprintf("getting missing hash for %q/%q", list, bucket))

	query := NewQuery(r.pool)

	missingHashes, err := query.GetMissingHash(ctx, list, bucket)

	log.Debug(fmt.Sprintf("reconciling, missing hash: %d", len(missingHashes)))
	if err != nil {
		return ReconcileReport{}, err
	}

	report := ReconcileReport{Bucket: bucket, Gaps: len(missingHashes)}
	if len(missingHashes) == 0 {
		return report, nil
	}

	results := make([]mailarchive.MailMessage, len(missingHashes))
	errs := make([]error, len(missingHashes))

	var waitGroup sync.WaitGroup
	gate := make(chan struct{}, 20)

	for i, h := range missingHashes {
		waitGroup.Go(func() {
			gate <- struct{}{}
			defer func() {
				<-gate
			}()

			log.Debug("reconcile: reconciling...",
				"hash", h,
				"list", list)

			msg, err := r.client.FetchMailMessageByHash(ctx, list, h)
			if err != nil {
				log.Debug("reconcile: failed", "hash", h)
				errs[i] = fmt.Errorf("hash %s: %w", h, err)
				return
			}

			results[i] = msg
		})
	}

	waitGroup.Wait()

	messages := make([]mailarchive.MailMessage, 0, len(results))

	for i := range results {
		if errs[i] == nil {
			messages = append(messages, results[i])
		}
	}

	report.Fetched = len(messages)
	report.Errored = len(missingHashes) - len(messages)

	for _, chunk := range chunked(messages, 25) {
		if _, err := r.messageStore.UpsertMany(ctx, list, bucket, chunk); err != nil {
			return report, fmt.Errorf("reconcile: store %s/%s: %w", list, bucket, err)
		}
	}

	return report, errors.Join(errs...)
}

func chunked[T any](arr []T, size int) [][]T {
	var out [][]T

	for i := 0; i < len(arr); i += size {
		end := min(i+size, len(arr))

		out = append(out, arr[i:end])
	}

	return out
}
