package pipeline

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kar1221/ietf-go/internal/clients/mailarchive"
	"github.com/kar1221/ietf-go/internal/logger"
	"github.com/kar1221/ietf-go/internal/pipeline/store"
	"github.com/kar1221/ietf-go/internal/rsync"
)

type Syncer struct {
	client     *mailarchive.Client
	mbox       *rsync.MBox
	pool       *pgxpool.Pool
	store      store.MessageStore
	manifest   *Manifest
	reconciler *Reconciler
}

func NewSyncer(mbox *rsync.MBox, client *mailarchive.Client, pool *pgxpool.Pool, store store.MessageStore, manifest *Manifest, reconciler *Reconciler) *Syncer {
	return &Syncer{
		mbox:       mbox,
		client:     client,
		pool:       pool,
		store:      store,
		manifest:   manifest,
		reconciler: reconciler,
	}
}

func (s *Syncer) Run(ctx context.Context, list string, force bool) error {
	if err := s.syncMailMessages(ctx, list, force); err != nil {
		return err
	}

	return nil
}

func (s *Syncer) syncMailMessages(ctx context.Context, list string, force bool) error {
	log.Info("rsyncing remote messages")
	if err := s.mbox.FetchWorkingGroup(ctx, list); err != nil {
		return err
	}
	log.Info("rsynced remote message successfully")

	localBuckets, err := s.mbox.GetLocalMessages(list)
	if err != nil {
		return err
	}

	manifestBuckets, err := s.manifest.Buckets(ctx, list)
	if err != nil {
		return err
	}

	local := make(map[string]struct{}, len(localBuckets))
	set := make(map[string]struct{}, len(localBuckets)+len(manifestBuckets))

	for _, b := range localBuckets {
		local[b] = struct{}{}
		set[b] = struct{}{}
	}

	for _, b := range manifestBuckets {
		set[b] = struct{}{}
	}

	for _, bucket := range slices.Sorted(maps.Keys(set)) {
		// Manifest refresh start
		log.Info(fmt.Sprintf("refreshing manifest for %q/%q", list, bucket))

		count, err := s.manifest.RefreshManifestBucket(ctx, list, bucket, force)
		if err != nil {
			log.Error(fmt.Sprintf("manifest refresh failed for %q/%q, skipping...: %q", list, bucket, err.Error()))
			continue
		}

		log.Info(fmt.Sprintf("refreshed manifest for %q/%q", list, bucket), "count", count)
		// Manifest refresh end

		// Bucket Upserting Start
		log.Info(fmt.Sprintf("syncing bucket %q", bucket))

		if _, ok := local[bucket]; ok {
			if err := s.upsertBucket(ctx, list, bucket, force); err != nil {
				log.Error(err.Error())
				continue
			}
		} else {
			log.Info("No messages in this bucket to be upserted")
		}

		log.Info(fmt.Sprintf("synced bucket %q", bucket))
		// Bucket Upserting End

		// Bucket reconcilation start
		log.Info(fmt.Sprintf("reconciling bucket for %q/%q", list, bucket))

		reconciled, err := s.reconciler.ReconcileBucket(ctx, list, bucket)
		if err != nil {
			log.Error(err.Error())
			continue
		}

		logger.NewReport(fmt.Sprintf("Reconcile report for %q/%q", list, bucket)).
			Add("errored", reconciled.Errored).
			Add("fetched", reconciled.Fetched).
			Add("gaps", reconciled.Gaps).
			Print()

		// Bucket reconcilation end
	}

	return nil
}

func (s *Syncer) upsertBucket(ctx context.Context, list, bucket string, force bool) error {
	canonical, err := s.manifest.HashesForBucket(ctx, list, bucket)
	if err != nil {
		return err
	}

	query := NewQuery(s.pool)

	for raw, err := range s.mbox.Read(ctx, list, bucket) {
		if err != nil {
			log.Error(err.Error())
			continue
		}

		log.Debug("mbox.read hit")
		message, merr := mailarchive.ParseMessage([]byte(raw), "")
		if merr != nil {
			log.Error(merr.Error())
			continue
		}

		// Archived-At is only a hint. If it is not a date-index hash,
		// this mbox copy is not part of the canonical mirror. Reconcile
		// will download the canonical entry if the date index has one.
		if message.Hash == nil {
			log.Debug("Message has no Archived-At header or Archived-At header has an empty value, skipping...")
			continue
		}
		if _, ok := canonical[*message.Hash]; !ok {
			continue
		}

		saved, err := query.IsLocallySaved(ctx, list, message)
		if err != nil {
			return err
		}
		if saved && !force {
			log.Info(fmt.Sprintf("Message %q is saved, skipping", *message.Hash))
			continue
		}

		result, err := s.store.Upsert(ctx, list, bucket, message)
		if err != nil {
			return err
		}

		log.Info(fmt.Sprintf("upsert successfully for %q, (%q/%q)", *message.Hash, list, bucket), "result", result)
	}

	return nil
}
