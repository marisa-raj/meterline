// Package relay moves committed outbox rows to Kafka.
//
// Delivery is at-least-once: if the process dies after publishing but before the
// rows are marked published, the same rows are published again. The aggregator
// removes the duplicates (see docs/design.md).
package relay

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Message is one record to publish.
type Message struct {
	Key   string
	Value []byte
}

// Publisher publishes a batch and returns only once every message is durably
// acknowledged, or returns an error.
type Publisher interface {
	Publish(ctx context.Context, msgs []Message) error
}

// Relay polls the outbox and publishes unsent rows.
type Relay struct {
	Pool           *pgxpool.Pool
	Pub            Publisher
	BatchSize      int
	Interval       time.Duration
	PublishTimeout time.Duration
	Log            *slog.Logger
}

const selectBatch = `
SELECT id, tenant_id, payload
FROM outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED`

const markPublished = `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`

// Run loops until ctx is cancelled. It drains a backlog without sleeping.
func (r *Relay) Run(ctx context.Context) error {
	for {
		n, err := r.Tick(ctx)
		if err != nil {
			r.Log.Error("relay tick failed", "err", err)
		}
		if err == nil && n == r.BatchSize {
			continue // more rows are probably waiting
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.Interval):
		}
	}
}

// Tick publishes at most one batch and returns how many rows it handled.
// Rows stay locked for the duration of the publish, so concurrent relays take
// disjoint batches. Keep BatchSize and PublishTimeout small.
func (r *Relay) Tick(ctx context.Context) (int, error) {
	tx, err := r.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	rows, err := tx.Query(ctx, selectBatch, r.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("select outbox: %w", err)
	}
	var (
		ids  []int64
		msgs []Message
	)
	for rows.Next() {
		var (
			id      int64
			tenant  string
			payload []byte
		)
		if err := rows.Scan(&id, &tenant, &payload); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan: %w", err)
		}
		ids = append(ids, id)
		msgs = append(msgs, Message{Key: tenant, Value: payload})
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("rows: %w", err)
	}
	if len(ids) == 0 {
		return 0, nil
	}

	pubCtx, cancel := context.WithTimeout(ctx, r.PublishTimeout)
	defer cancel()
	if err := r.Pub.Publish(pubCtx, msgs); err != nil {
		// Rolling back leaves the rows unpublished, so they are retried.
		return 0, fmt.Errorf("publish: %w", err)
	}
	if _, err := tx.Exec(ctx, markPublished, ids); err != nil {
		return 0, fmt.Errorf("mark published: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return len(ids), nil
}
