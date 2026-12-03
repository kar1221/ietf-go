package store

import (
	"context"

	"github.com/kar1221/ietf-go/internal/clients/mailarchive"
)

type UpsertResult string

const (
	Inserted UpsertResult = "inserted"
	Ignored  UpsertResult = "ignored"
	Merged   UpsertResult = "merged"
)

type MessageStore interface {
	Upsert(ctx context.Context, list, bucket string, msg mailarchive.MailMessage) (UpsertResult, error)
	UpsertMany(ctx context.Context, list, bucket string, msgs []mailarchive.MailMessage) (map[string]UpsertResult, error)
	GetByBucket(ctx context.Context, list, bucket string) ([]mailarchive.MailMessage, error)
	HashesInBucket(ctx context.Context, list, bucket string) (map[string]struct{}, error)
}
