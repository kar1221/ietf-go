// Package store is for handling upserting data to the local database
package store

import (
	"context"
	"fmt"
	"net/mail"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kar1221/ietf/internal/clients/mailarchive"
	"github.com/kar1221/ietf/internal/db"
	"github.com/kar1221/ietf/internal/logger"
)

var log = logger.New("store")

type PostgresMessageStore struct {
	pool *pgxpool.Pool
}

func NewPostgresMessageStore(pool *pgxpool.Pool) *PostgresMessageStore {
	return &PostgresMessageStore{pool: pool}
}

func (s *PostgresMessageStore) Upsert(ctx context.Context, list, bucket string, msg mailarchive.MailMessage) (UpsertResult, error) {
	return db.WithTransaction(ctx, s.pool, func(tx db.Tx) (UpsertResult, error) {
		return s.upsertWith(ctx, s.pool, list, bucket, msg)
	})
}

func (s *PostgresMessageStore) UpsertMany(ctx context.Context, list, bucket string, msgs []mailarchive.MailMessage) (map[string]UpsertResult, error) {
	return db.WithTransaction(ctx, s.pool, func(tx db.Tx) (map[string]UpsertResult, error) {
		result := make(map[string]UpsertResult)

		for _, msg := range msgs {
			res, err := s.upsertWith(ctx, tx, list, bucket, msg)
			if err != nil {
				return nil, err
			}

			key := identityKey(msg)
			if key == "" {
				continue
			}

			result[key] = res
		}

		return result, nil
	})
}

func (s *PostgresMessageStore) GetByBucket(ctx context.Context, list, bucket string) ([]mailarchive.MailMessage, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT hash, subject, from_name, from_address, to_addrs, cc_addrs, content,
				sent_at, message_id, in_reply_to, reference
		FROM messages
		WHERE (list = $1 AND bucket = $2)`, list, bucket)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []mailarchive.MailMessage

	for rows.Next() {
		var (
			hash, messageID, inReplyTo *string
			subject, fromName          string
			fromAddr, content          string
			toAddrs, ccAddrs           []string
			reference                  []string
			sentAt                     *time.Time
		)

		if err := rows.Scan(&hash, &subject, &fromName, &fromAddr, &toAddrs, &ccAddrs,
			&content, &sentAt, &messageID, &inReplyTo, &reference); err != nil {
			return nil, err
		}

		out = append(out, mailarchive.MailMessage{
			Hash:       hash,
			MessageID:  messageID,
			Subject:    subject,
			From:       mail.Address{Name: fromName, Address: fromAddr},
			To:         addressesFromStrings(toAddrs),
			Cc:         addressesFromStrings(ccAddrs),
			Content:    content,
			Date:       sentAt,
			InReplyTo:  inReplyTo,
			References: reference,
		})
	}

	return out, rows.Err()
}

func (s *PostgresMessageStore) HashesInBucket(ctx context.Context, list, bucket string) (map[string]struct{}, error) {
	rows, err := s.pool.Query(ctx, `
			SELECT hash FROM messages
			WHERE (list = $1 AND bucket = $2 AND hash IS NOT NULL)
		`, list, bucket)
	if err != nil {
		return nil, fmt.Errorf("store: get by bucket %s/%s: query: %w", list, bucket, err)
	}
	defer rows.Close()

	out := make(map[string]struct{})

	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			return nil, fmt.Errorf("store: get by bucket %s/%s: scan: %w", list, bucket, err)
		}

		out[hash] = struct{}{}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: get by bucket: %s/%s: iterate: %w", list, bucket, err)
	}

	return out, nil
}

func (s *PostgresMessageStore) upsertWith(ctx context.Context, db db.Execer, list, bucket string, msg mailarchive.MailMessage) (UpsertResult, error) {
	if err := validate(msg); err != nil {
		return "", err
	}

	if msg.Hash == nil && msg.MessageID == nil {
		log.Warn("message has no hash nor messageId: ", "subject", msg.Subject)
		return Ignored, nil
	}

	type foundRow struct {
		id        int64
		hash      *string
		messageID *string
	}

	var found []foundRow

	rows, err := db.Query(ctx, `
		SELECT id, hash, message_id FROM messages
		WHERE (list = $1 AND hash IS NOT NULL AND hash = $2)
		OR (list = $1 AND message_id IS NOT NULL AND message_id = $3)
		`, list, msg.Hash, msg.MessageID)
	if err != nil {
		return "", err
	}
	defer rows.Close()

	for rows.Next() {
		var f foundRow
		if err := rows.Scan(&f.id, &f.hash, &f.messageID); err != nil {
			rows.Close()
			return "", err
		}

		found = append(found, f)
	}

	if err := rows.Err(); err != nil {
		return "", err
	}

	switch len(found) {
	case 0:
		if err := insertWith(ctx, db, list, bucket, msg); err != nil {
			return "", err
		}

		return Inserted, nil

	case 1:
		row := found[0]

		if row.hash != nil && msg.Hash != nil && *row.hash != *msg.Hash {
			log.Warn("Identity conflict on hash, overwritting hash", "\n",
				"list: ", list, "\n",
				"bucket: ", bucket, "\n",
				"subject: ", msg.Subject, "\n",
				"stored: ", *row.hash, "\n",
				"incoming: ", *msg.Hash, "\n",
				"message_id: ", orEmpty(msg.MessageID))
		}

		if row.messageID != nil && msg.MessageID != nil && *row.messageID != *msg.MessageID {
			log.Warn("Identity conflict on message_id", "\n",
				"list: ", list, "\n",
				"bucket: ", bucket, "\n",
				"subject: ", msg.Subject, "\n",
				"stored: ", *row.messageID, "\n",
				"incoming: ", *msg.MessageID, "\n",
				"hash: ", orEmpty(msg.Hash))
		}

		if err := updateWith(ctx, db, row.id, bucket, msg); err != nil {
			return "", err
		}

		return Merged, nil

	default:
		ids := make([]string, 0, len(found))
		for _, f := range found {
			ids = append(ids, fmt.Sprintf("%d", f.id))
		}

		log.Warn("Duplicate rows require manual merge, ignoring",
			"list", list,
			"bucket", bucket,
			"ids", ids,
			"hash", orEmpty(msg.Hash),
			"message_id", orEmpty(msg.MessageID))

		return Ignored, nil
	}
}

func insertWith(ctx context.Context, db db.Execer, list, bucket string, msg mailarchive.MailMessage) error {
	_, err := db.Exec(ctx, `
		INSERT INTO messages
		(list, bucket, hash, message_id, subject, from_name, from_address, content, sent_at, in_reply_to, reference, to_addrs, cc_addrs)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
		list, bucket, msg.Hash, msg.MessageID, msg.Subject,
		msg.From.Name, msg.From.Address, msg.Content, msg.Date,
		msg.InReplyTo, msg.References, addrStrings(msg.To), addrStrings(msg.Cc))
	if err != nil {
		return fmt.Errorf("store: insert: %w", err)
	}

	return nil
}

func updateWith(ctx context.Context, q db.Execer, id int64, bucket string, msg mailarchive.MailMessage) error {
	_, err := q.Exec(ctx, `
		UPDATE messages SET
			bucket      = $2, -- Prefer bucket from date index page.
			hash        = $3, -- Prefer hash from date index page
			message_id  = COALESCE(message_id, $4),
			subject     = COALESCE(NULLIF(subject, ''), $5),
			from_name   = COALESCE(NULLIF(from_name, ''), $6),
			from_address= COALESCE(NULLIF(from_address, ''), $7),
			content     = COALESCE(NULLIF(content, ''), $8),
			sent_at     = COALESCE(sent_at, $9),
			in_reply_to = COALESCE(in_reply_to, $10),
			reference   = COALESCE(NULLIF(reference, '{}'), $11),
			to_addrs    = COALESCE(NULLIF(to_addrs, '{}'), $12),
			cc_addrs    = COALESCE(NULLIF(cc_addrs, '{}'), $13)
		WHERE id = $1`,
		id, bucket, msg.Hash, msg.MessageID, msg.Subject,
		msg.From.Name, msg.From.Address, msg.Content, msg.Date,
		msg.InReplyTo, msg.References, addrStrings(msg.To), addrStrings(msg.Cc))
	if err != nil {
		return fmt.Errorf("store: update: %w", err)
	}

	return nil
}

func addrStrings(address []mail.Address) []string {
	out := make([]string, 0, len(address))
	for _, a := range address {
		out = append(out, a.Address)
	}

	return out
}

func validate(msg mailarchive.MailMessage) error {
	if msg.Date != nil && msg.Date.IsZero() {
		return fmt.Errorf("store: message %v has an invalid (zero) date", msg.Hash)
	}

	return nil
}

func orEmpty(s *string) string {
	if s == nil {
		return ""
	}

	return *s
}

func identityKey(msg mailarchive.MailMessage) string {
	if msg.Hash != nil {
		return *msg.Hash
	}

	if msg.MessageID != nil {
		return *msg.MessageID
	}

	return ""
}

func addressesFromStrings(raw []string) []mail.Address {
	out := make([]mail.Address, 0, len(raw))
	for _, addr := range raw {
		out = append(out, mail.Address{Address: addr})
	}

	return out
}
