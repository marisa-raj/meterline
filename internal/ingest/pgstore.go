package ingest

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/marisa-raj/meterline/internal/event"
)

// PGStore writes events and outbox rows in one transaction.
type PGStore struct {
	Pool *pgxpool.Pool
}

const insertEvent = `
INSERT INTO usage_events (tenant_id, event_id, meter, quantity, occurred_at, properties)
VALUES ($1, $2, $3, $4::numeric, $5, $6)
ON CONFLICT (tenant_id, event_id) DO NOTHING`

const insertOutbox = `
INSERT INTO outbox (tenant_id, event_id, payload) VALUES ($1, $2, $3)`

func (s *PGStore) Insert(ctx context.Context, tenant string, evs []event.Event) ([]Outcome, error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	outcomes := make([]Outcome, len(evs))
	for i, ev := range evs {
		props, err := json.Marshal(propsOrEmpty(ev.Properties))
		if err != nil {
			return nil, fmt.Errorf("marshal properties: %w", err)
		}
		tag, err := tx.Exec(ctx, insertEvent,
			tenant, ev.EventID, ev.Meter, ev.Quantity.String(), ev.OccurredAt, props)
		if err != nil {
			return nil, fmt.Errorf("insert event: %w", err)
		}
		if tag.RowsAffected() == 0 {
			outcomes[i] = Duplicate
			continue
		}

		payload, err := json.Marshal(event.Envelope{TenantID: tenant, Event: ev})
		if err != nil {
			return nil, fmt.Errorf("marshal envelope: %w", err)
		}
		if _, err := tx.Exec(ctx, insertOutbox, tenant, ev.EventID, payload); err != nil {
			return nil, fmt.Errorf("insert outbox: %w", err)
		}
		outcomes[i] = Accepted
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	return outcomes, nil
}

func propsOrEmpty(p map[string]any) map[string]any {
	if p == nil {
		return map[string]any{}
	}
	return p
}
