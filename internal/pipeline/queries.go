package pipeline

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kar1221/ietf-go/internal/clients/mailarchive"
)

type Query struct {
	pool *pgxpool.Pool
}

func NewQuery(pool *pgxpool.Pool) *Query {
	return &Query{
		pool: pool,
	}
}

func (q *Query) GetMissingHash(ctx context.Context, list, bucket string) ([]string, error) {
	rows, err := q.pool.Query(ctx, `
		SELECT m.hash FROM manifest_entries m
		WHERE m.list = $1 AND m.bucket = $2
		AND NOT EXISTS (SELECT 1 FROM messages s
					WHERE s.list = $1 AND s.bucket = $2 AND s.hash = m.hash)`,
		list, bucket)
	if err != nil {
		return nil, fmt.Errorf("reconcile: find missing %s/%s: query: %w", list, bucket, err)
	}
	defer rows.Close()

	var result []string

	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			return nil, fmt.Errorf("reconcile: find missing %s/%s: scan: %w", list, bucket, err)
		}

		result = append(result, hash)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reconcile: find missing %s/%s: iterate: %w", list, bucket, err)
	}

	return result, nil
}

func (q *Query) IsLocallySaved(ctx context.Context, list string, message mailarchive.MailMessage) (bool, error) {
	row := q.pool.QueryRow(ctx, `
		SELECT count(*)::int as count FROM messages m
			WHERE m.list = $1
				AND (
					(m.hash IS NOT NULL AND m.hash = $2) OR
					(m.message_id IS NOT NULL AND m.message_id = $3)
				)
	`, list, message.Hash, message.MessageID)

	var count int
	if err := row.Scan(&count); err != nil {
		return false, fmt.Errorf("query: error scaning count")
	}

	return count > 0, nil
}
