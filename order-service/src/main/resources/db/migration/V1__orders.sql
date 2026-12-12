CREATE TABLE orders (
    id uuid PRIMARY KEY,
    customer_id text NOT NULL,
    request_key varchar(128) NOT NULL,
    request_hash bytea NOT NULL,
    version integer NOT NULL CHECK (version > 0),
    status text NOT NULL,
    snapshot bytea NOT NULL,
    UNIQUE (customer_id, request_key)
);

CREATE TABLE saga_instance (
    id uuid PRIMARY KEY,
    order_id uuid UNIQUE NOT NULL REFERENCES orders,
    state text NOT NULL,
    deadline timestamptz,
    payment_due boolean NOT NULL DEFAULT false,
    attempt integer NOT NULL DEFAULT 0,
    traceparent text NOT NULL,
    tracestate text NOT NULL
);
CREATE INDEX overdue ON saga_instance(deadline) WHERE deadline IS NOT NULL;
CREATE INDEX payments_due ON saga_instance(deadline) WHERE payment_due;

CREATE TABLE outbox (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid UNIQUE NOT NULL,
    aggregate_id uuid NOT NULL REFERENCES orders,
    topic text NOT NULL,
    payload bytea NOT NULL,
    tracestate text NOT NULL,
    available_at timestamptz NOT NULL,
    published_at timestamptz
);
CREATE INDEX head_of_line ON outbox(aggregate_id, seq) WHERE published_at IS NULL;
CREATE INDEX ready ON outbox(available_at, seq) WHERE published_at IS NULL;

CREATE TABLE inbox (
    event_id uuid PRIMARY KEY,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE shedlock (
    name varchar(64) PRIMARY KEY,
    lock_until timestamp(3) NOT NULL,
    locked_at timestamp(3) NOT NULL,
    locked_by varchar(255) NOT NULL
);
