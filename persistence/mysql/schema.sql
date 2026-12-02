-- Install the transactional event queues in the same MySQL 8 database as the business tables.

CREATE TABLE IF NOT EXISTS `outbox_streams` (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'Local identifier for one ordering key',
  partition_key VARBINARY(512) NOT NULL COMMENT 'Stable ordering key for events in this stream',
  last_sequence BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'Last position assigned by a committed producer transaction',
  PRIMARY KEY (id),
  UNIQUE KEY uk_outbox_stream_key (partition_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Serializes enqueue transactions for each ordering key';

CREATE TABLE IF NOT EXISTS `outbox_events` (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'Local outbox row identifier for operations',
  stream_id BIGINT UNSIGNED NOT NULL COMMENT 'Local stream that determines publish order',
  stream_sequence BIGINT UNSIGNED NOT NULL COMMENT 'Position assigned while locking the stream in the producer transaction',
  event_source VARBINARY(1024) NOT NULL COMMENT 'CloudEvents source URI reference',
  event_id VARBINARY(512) NOT NULL COMMENT 'CloudEvents ID within the source',
  payload JSON NOT NULL COMMENT 'CloudEvents 1.0 structured JSON envelope',
  status TINYINT UNSIGNED NOT NULL DEFAULT 1 COMMENT '1 pending, 2 leased, 3 published, 4 dead, 5 skipped',
  attempts INT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'Number of claimed attempts since enqueue or explicit replay',
  available_at DATETIME(3) NOT NULL COMMENT 'UTC time when a pending event becomes eligible',
  lease_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL COMMENT 'Unique fencing token for the current claim',
  lease_until DATETIME(3) NULL COMMENT 'UTC expiry of the current claim',
  last_error VARCHAR(128) NULL COMMENT 'Operational reason code for the most recent failed attempt or skip',
  created_at DATETIME(3) NOT NULL COMMENT 'UTC time when the event was enqueued',
  finished_at DATETIME(3) NULL COMMENT 'UTC time when the event became published, dead, or skipped',
  PRIMARY KEY (id),
  UNIQUE KEY uk_outbox_event_identity (event_source, event_id),
  UNIQUE KEY uk_outbox_stream_sequence (stream_id, stream_sequence),
  KEY idx_outbox_dispatch (status, available_at, id),
  KEY idx_outbox_lease (status, lease_until, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='CloudEvents committed with producer business state and delivered at least once';

CREATE TABLE IF NOT EXISTS `inbox_streams` (
  consumer_name VARBINARY(128) NOT NULL COMMENT 'Stable name of the consumer that owns this stream',
  protocol VARBINARY(32) NOT NULL COMMENT 'Messaging protocol that delivered the record',
  destination VARBINARY(1024) NOT NULL COMMENT 'Broker queue or stream name',
  partition_no INT NOT NULL COMMENT 'Broker partition, or zero for unpartitioned destinations',
  stream_key BINARY(32) NOT NULL COMMENT 'SHA-256 digest of the ordering key',
  last_sequence BIGINT UNSIGNED NOT NULL COMMENT 'Last sequence allocated while persisting a receipt',
  PRIMARY KEY (consumer_name, protocol, destination, partition_no, stream_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Serializes inbox receipts per key for transports without broker sequences';

CREATE TABLE IF NOT EXISTS `event_consumer_receipts` (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'Local inbox row identifier for operations',
  consumer_name VARBINARY(128) NOT NULL COMMENT 'Stable name of the consumer that owns this receipt',
  event_source VARBINARY(1024) NULL COMMENT 'CloudEvents source, NULL for invalid records',
  event_id VARBINARY(512) NULL COMMENT 'CloudEvents ID within the source, NULL for invalid records',
  protocol VARBINARY(32) NOT NULL COMMENT 'Messaging protocol that delivered the record',
  destination VARBINARY(1024) NOT NULL COMMENT 'Broker topic, queue, or stream name',
  partition_no INT NOT NULL COMMENT 'Broker partition, or zero for unpartitioned destinations',
  broker_sequence BIGINT UNSIGNED NULL COMMENT 'Broker log position when the transport provides one',
  stream_sequence BIGINT UNSIGNED NULL COMMENT 'Broker log position or locally allocated ordering sequence',
  partition_key MEDIUMBLOB NULL COMMENT 'Original broker ordering key when present',
  stream_key BINARY(32) NULL COMMENT 'SHA-256 digest of the ordering key when present',
  payload JSON NULL COMMENT 'CloudEvents envelope, NULL for invalid records',
  trace_context JSON NULL COMMENT 'W3C trace context for the asynchronous handler',
  status TINYINT UNSIGNED NOT NULL DEFAULT 1 COMMENT '1 pending, 2 leased, 3 applied, 4 dead, 5 ignored or skipped',
  attempts INT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'Number of claimed attempts since receipt or explicit replay',
  available_at DATETIME(3) NOT NULL COMMENT 'UTC time when a pending receipt becomes eligible',
  lease_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL COMMENT 'Unique fencing token for the current claim',
  lease_until DATETIME(3) NULL COMMENT 'UTC expiry of the current claim',
  last_error VARCHAR(128) NULL COMMENT 'Operational reason code for the most recent failure or skip',
  created_at DATETIME(3) NOT NULL COMMENT 'UTC time when the record was durably received',
  finished_at DATETIME(3) NULL COMMENT 'UTC time when the receipt became applied, dead, ignored, or skipped',
  PRIMARY KEY (id),
  UNIQUE KEY uk_receipts_event_identity (consumer_name, event_source, event_id),
  UNIQUE KEY uk_receipts_position (consumer_name, protocol, destination, partition_no, broker_sequence),
  KEY idx_receipts_stream (consumer_name, protocol, destination, partition_no, stream_key, stream_sequence),
  KEY idx_receipts_dispatch (consumer_name, status, available_at, id),
  KEY idx_receipts_lease (consumer_name, status, lease_until, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Durable consumer queue and CloudEvents idempotency receipts';
