-- Tests for the schema, the roles and the CDC configuration.
-- They run as superuser inside a transaction that is rolled back at the end, so they leave
-- no data behind. Each check prints "ok - ..." and the first failure aborts the run.
\set ON_ERROR_STOP 1
SET client_min_messages = notice;
\o /dev/null

-- Outside the transaction: a logical slot cannot be created in a transaction that has
-- already written (creating the helper functions counts as a catalog write).
SET ROLE debezium;
SELECT pg_create_logical_replication_slot('__test_slot', 'pgoutput');
SELECT pg_drop_replication_slot('__test_slot');
RESET ROLE;
\echo '  ok - debezium can create and drop slots (used by debezium/resync.sh)'

BEGIN;

-- Runs `sql` as `role` and requires it to fail with SQLSTATE `code`.
CREATE FUNCTION pg_temp.expect_error(role text, sql text, code text, label text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    BEGIN
        EXECUTE format('SET LOCAL ROLE %I', role);
        EXECUTE sql;
    EXCEPTION WHEN OTHERS THEN
        IF SQLSTATE = code THEN
            RAISE NOTICE 'ok - %', label;
            RETURN;   -- the sub-block is rolled back, including SET LOCAL ROLE
        END IF;
        RAISE EXCEPTION 'FAIL - %: expected SQLSTATE %, got % (%)', label, code, SQLSTATE, SQLERRM;
    END;
    RAISE EXCEPTION 'FAIL - %: expected error % but there was none', label, code;
END;
$$;

CREATE FUNCTION pg_temp.check(cond boolean, label text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    IF cond IS NOT TRUE THEN RAISE EXCEPTION 'FAIL - %', label; END IF;
    RAISE NOTICE 'ok - %', label;
END;
$$;

-- ------------------------------------------------------------------ configuration
SELECT pg_temp.check(current_setting('wal_level') = 'logical', 'wal_level = logical');
SELECT pg_temp.check(current_setting('max_slot_wal_keep_size') = '256MB', 'max_slot_wal_keep_size = 256MB');
SELECT pg_temp.check(current_setting('log_replication_commands') = 'on', 'log_replication_commands = on');

-- ------------------------------------------------------------------ roles
SELECT pg_temp.check(
    (SELECT NOT rolsuper AND NOT rolreplication AND NOT rolcreatedb AND NOT rolcreaterole FROM pg_roles WHERE rolname = 'app'),
    'app is not superuser and has no REPLICATION');
SELECT pg_temp.check(
    (SELECT NOT rolsuper AND rolreplication FROM pg_roles WHERE rolname = 'debezium'),
    'debezium has REPLICATION and is not superuser');

-- Slot creation goes first: it is not allowed in a transaction that has already written
SELECT pg_temp.expect_error('app', $$SELECT pg_create_logical_replication_slot('x', 'pgoutput')$$,
    '42501', 'app cannot create replication slots');
SELECT pg_temp.expect_error('app', 'CREATE TABLE public.intruder (id int)', '42501', 'app cannot create tables');
SELECT pg_temp.expect_error('app', 'DROP TABLE products', '42501', 'app cannot drop the table');
SELECT pg_temp.expect_error('app', 'ALTER TABLE products REPLICA IDENTITY DEFAULT', '42501',
    'app cannot change the REPLICA IDENTITY');
SELECT pg_temp.expect_error('debezium', $$INSERT INTO products (name) VALUES ('x')$$, '42501', 'debezium cannot INSERT');
SELECT pg_temp.expect_error('debezium', 'UPDATE products SET price = 1', '42501', 'debezium cannot UPDATE');
SELECT pg_temp.expect_error('debezium', 'DELETE FROM products', '42501', 'debezium cannot DELETE');

SET LOCAL ROLE debezium;
SELECT pg_temp.check((SELECT count(*) FROM products) = 3, 'debezium can read products (snapshot) and there are 3 seed rows');
RESET ROLE;

-- ------------------------------------------------------------------ CRUD as app
SET LOCAL ROLE app;
INSERT INTO products (name, price) VALUES ('Webcam', 59.999);
SELECT pg_temp.check((SELECT price = 60.00 FROM products WHERE name = 'Webcam'),
    'app can INSERT (NUMERIC(10,2) rounds to 2 decimals)');
UPDATE products SET price = 61 WHERE name = 'Webcam';
DELETE FROM products WHERE name = 'Webcam';
SELECT pg_temp.check(NOT EXISTS (SELECT 1 FROM products WHERE name = 'Webcam'), 'app can UPDATE and DELETE');
SELECT pg_temp.check((SELECT count(*) FROM cdc_slot_status) >= 0, 'app can read cdc_slot_status');
RESET ROLE;

-- ------------------------------------------------------------------ constraints
SELECT pg_temp.expect_error('app', $$INSERT INTO products (name, price) VALUES ('x', -1)$$, '23514', 'CHECK: negative price');
SELECT pg_temp.expect_error('app', $$INSERT INTO products (name, price) VALUES ('   ', 1)$$, '23514', 'CHECK: blank name');
SELECT pg_temp.expect_error('app', $$INSERT INTO products (name, price) VALUES ('x', 100000000)$$, '22003',
    'NUMERIC(10,2): price out of range');
SELECT pg_temp.expect_error('app', $$INSERT INTO products (id, name) VALUES (999, 'x')$$, '428C9',
    'id GENERATED ALWAYS: cannot be set by hand');

-- ------------------------------------------------------------------ trigger updated_at
INSERT INTO products (name, created_at, updated_at) VALUES ('__trigger__', '2000-01-01', '2000-01-01');
UPDATE products SET description = 'edited with psql' WHERE name = '__trigger__';
SELECT pg_temp.check(
    (SELECT updated_at = now() AND created_at = '2000-01-01' FROM products WHERE name = '__trigger__'),
    'the trigger updates updated_at (and leaves created_at alone)');
UPDATE products SET updated_at = '1999-01-01' WHERE name = '__trigger__';
SELECT pg_temp.check((SELECT updated_at = now() FROM products WHERE name = '__trigger__'),
    'updated_at cannot be faked from an UPDATE');

-- ------------------------------------------------------------------ CDC
SELECT pg_temp.check(
    (SELECT relreplident = 'f' FROM pg_class WHERE oid = 'products'::regclass), 'products has REPLICA IDENTITY FULL');
SELECT pg_temp.check(
    (SELECT array_agg(tablename::text ORDER BY tablename) = ARRAY['debezium_heartbeat', 'products']
     FROM pg_publication_tables WHERE pubname = 'cdc_products'),
    'publication cdc_products contains products and debezium_heartbeat');

-- ------------------------------------------------------------------ heartbeat
-- The same query as heartbeat.action.query (run twice: the 2nd time it is an UPDATE)
SET LOCAL ROLE debezium;
INSERT INTO public.debezium_heartbeat (id, beat_at) VALUES (1, now())
    ON CONFLICT (id) DO UPDATE SET beat_at = EXCLUDED.beat_at;
INSERT INTO public.debezium_heartbeat (id, beat_at) VALUES (1, now())
    ON CONFLICT (id) DO UPDATE SET beat_at = EXCLUDED.beat_at;
SELECT pg_temp.check((SELECT count(*) = 1 FROM debezium_heartbeat), 'debezium can run the heartbeat (1-row upsert)');
RESET ROLE;
SELECT pg_temp.expect_error('app', 'UPDATE debezium_heartbeat SET beat_at = now()', '42501', 'app cannot touch the heartbeat');
SELECT pg_temp.expect_error('debezium', 'DELETE FROM debezium_heartbeat', '42501', 'debezium cannot delete from the heartbeat');

ROLLBACK;
\o
\echo 'All Postgres tests passed'
