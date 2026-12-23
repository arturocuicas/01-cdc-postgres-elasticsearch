-- Debezium heartbeat (heartbeat.action.query in debezium/postgres-connector.json).
-- Problem: a slot is per database, but Debezium only confirms its position (LSN) when it
-- receives changes from the published tables. If products does not change for hours while
-- other tables do, the slot does not advance and Postgres retains all that WAL. Debezium
-- writes here every few seconds: a change arrives through the slot, Debezium confirms the
-- LSN and Postgres releases the WAL.
CREATE TABLE debezium_heartbeat (
    id      INTEGER     PRIMARY KEY,
    beat_at TIMESTAMPTZ NOT NULL
);
COMMENT ON TABLE debezium_heartbeat IS 'A single row Debezium updates periodically so the slot keeps advancing.';
GRANT SELECT, INSERT, UPDATE ON debezium_heartbeat TO debezium;

-- Publication: which tables pgoutput emits through the replication slot.
-- It is created here (and not with Debezium's publication.autocreate.mode) because creating
-- it requires owning the table, and the debezium role does not and should not own it.
-- debezium_heartbeat must be in the publication so its changes come through the slot; it is
-- not in the connector's table.include.list, so it produces no events in Kafka.
CREATE PUBLICATION cdc_products FOR TABLE products, debezium_heartbeat;

-- Replication slot status: how much WAL they retain and how much room is left
-- before max_slot_wal_keep_size invalidates them.
--
--   SELECT * FROM cdc_slot_status;
CREATE VIEW cdc_slot_status AS
SELECT
    slot_name,
    plugin,
    active,                                         -- is a consumer (Debezium) connected?
    wal_status,                                     -- reserved | extended | unreserved | lost
    pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))         AS retained_wal,
    pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS pending_to_confirm,
    pg_size_pretty(safe_wal_size)                   AS room_before_invalidation,
    confirmed_flush_lsn
FROM pg_replication_slots;

GRANT SELECT ON cdc_slot_status TO app, debezium;
