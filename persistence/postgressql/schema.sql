-- Install the transactional queues in the PostgreSQL schema used by the application's pool.
CREATE TABLE IF NOT EXISTS outbox_streams (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  partition_key bytea NOT NULL UNIQUE CHECK (octet_length(partition_key) BETWEEN 1 AND 512),
  last_sequence bigint NOT NULL CHECK (last_sequence > 0)
);

CREATE TABLE IF NOT EXISTS outbox_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  stream_id bigint NOT NULL,
  stream_sequence bigint NOT NULL,
  event_source bytea NOT NULL CHECK (octet_length(event_source) BETWEEN 1 AND 1024),
  event_id bytea NOT NULL CHECK (octet_length(event_id) BETWEEN 1 AND 512),
  payload json NOT NULL,
  status smallint NOT NULL DEFAULT 1 CHECK (status BETWEEN 1 AND 5),
  attempts bigint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  available_at timestamptz NOT NULL,
  lease_token text,
  lease_until timestamptz,
  last_error text,
  created_at timestamptz NOT NULL,
  finished_at timestamptz,
  UNIQUE (event_source, event_id),
  UNIQUE (stream_id, stream_sequence)
);

CREATE INDEX IF NOT EXISTS idx_outbox_dispatch ON outbox_events (status, available_at, id);
CREATE INDEX IF NOT EXISTS idx_outbox_lease ON outbox_events (status, lease_until, id);

CREATE TABLE IF NOT EXISTS inbox_streams (
  consumer_name bytea NOT NULL CHECK (octet_length(consumer_name) BETWEEN 1 AND 128),
  protocol bytea NOT NULL CHECK (octet_length(protocol) BETWEEN 1 AND 32),
  destination bytea NOT NULL CHECK (octet_length(destination) BETWEEN 1 AND 1024),
  partition_no integer NOT NULL CHECK (partition_no >= 0),
  stream_key bytea NOT NULL CHECK (octet_length(stream_key) = 32),
  last_sequence numeric(20,0) NOT NULL CHECK (last_sequence BETWEEN 1 AND 18446744073709551615),
  PRIMARY KEY (consumer_name, protocol, destination, partition_no, stream_key)
);

CREATE TABLE IF NOT EXISTS event_consumer_receipts (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  consumer_name bytea NOT NULL CHECK (octet_length(consumer_name) BETWEEN 1 AND 128),
  event_source bytea CHECK (octet_length(event_source) BETWEEN 1 AND 1024),
  event_id bytea CHECK (octet_length(event_id) BETWEEN 1 AND 512),
  protocol bytea NOT NULL CHECK (octet_length(protocol) BETWEEN 1 AND 32),
  destination bytea NOT NULL CHECK (octet_length(destination) BETWEEN 1 AND 1024),
  partition_no integer NOT NULL CHECK (partition_no >= 0),
  broker_sequence numeric(20,0) CHECK (broker_sequence BETWEEN 0 AND 18446744073709551615),
  stream_sequence numeric(20,0) CHECK (stream_sequence BETWEEN 0 AND 18446744073709551615),
  partition_key bytea,
  stream_key bytea CHECK (octet_length(stream_key) = 32),
  payload json,
  trace_context json,
  status smallint NOT NULL DEFAULT 1 CHECK (status BETWEEN 1 AND 5),
  attempts bigint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  available_at timestamptz NOT NULL,
  lease_token text,
  lease_until timestamptz,
  last_error text,
  created_at timestamptz NOT NULL,
  finished_at timestamptz,
  UNIQUE (consumer_name, event_source, event_id),
  UNIQUE (consumer_name, protocol, destination, partition_no, broker_sequence)
);

CREATE INDEX IF NOT EXISTS idx_receipts_stream ON event_consumer_receipts
  (consumer_name, protocol, destination, partition_no, stream_key, stream_sequence);
CREATE INDEX IF NOT EXISTS idx_receipts_dispatch ON event_consumer_receipts (consumer_name, status, available_at, id);
CREATE INDEX IF NOT EXISTS idx_receipts_lease ON event_consumer_receipts (consumer_name, status, lease_until, id);

COMMENT ON TABLE outbox_streams IS 'Serializes producers for each ordering key';
COMMENT ON TABLE outbox_events IS 'CloudEvents committed with producer business state and delivered at least once';
COMMENT ON TABLE event_consumer_receipts IS 'Durable Inbox and consumer-scoped broker and CloudEvents idempotency records';
COMMENT ON COLUMN outbox_events.status IS '1 pending, 2 leased, 3 published, 4 dead, 5 skipped';
COMMENT ON COLUMN event_consumer_receipts.status IS '1 pending, 2 leased, 3 applied, 4 dead, 5 ignored or skipped';
COMMENT ON TABLE inbox_streams IS 'Allocates ordered Inbox sequences for keyed transports that do not provide broker positions';
