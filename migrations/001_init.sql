-- Meterline schema v1

-- Source of truth for accepted usage. Immutable: rows are never updated.
CREATE TABLE usage_events (
    tenant_id   text          NOT NULL,
    event_id    text          NOT NULL,
    meter       text          NOT NULL,
    quantity    numeric(24,6) NOT NULL CHECK (quantity >= 0),
    occurred_at timestamptz   NOT NULL,
    received_at timestamptz   NOT NULL DEFAULT now(),
    properties  jsonb         NOT NULL DEFAULT '{}',
    PRIMARY KEY (tenant_id, event_id)
);

-- Transactional outbox: written in the same transaction as usage_events.
CREATE TABLE outbox (
    id           bigserial   PRIMARY KEY,
    tenant_id    text        NOT NULL,
    event_id     text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Consumer-side dedupe. Written in the same transaction as the rollup upsert.
CREATE TABLE applied_events (
    tenant_id  text        NOT NULL,
    event_id   text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, event_id)
);

-- Per-minute rollups keyed by event time.
CREATE TABLE usage_rollups (
    tenant_id    text          NOT NULL,
    meter        text          NOT NULL,
    bucket_start timestamptz   NOT NULL,
    quantity     numeric(24,6) NOT NULL,
    event_count  bigint        NOT NULL,
    PRIMARY KEY (tenant_id, meter, bucket_start)
);
