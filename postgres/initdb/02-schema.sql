-- The table replicated through CDC. The superuser creates (and owns) it:
-- app and debezium only get the permissions they need.
CREATE TABLE products (
    id          INTEGER       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT          NOT NULL,
    description TEXT          NOT NULL DEFAULT '',
    price       NUMERIC(10,2) NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),

    -- The API already validates this, but the source of truth protects itself:
    -- it also applies to anyone writing with psql or any other tool.
    CONSTRAINT products_name_not_blank     CHECK (btrim(name) <> ''),
    CONSTRAINT products_price_non_negative CHECK (price >= 0)
);

COMMENT ON TABLE products IS 'Source of truth. Debezium replicates its changes to Elasticsearch through Kafka.';

-- updated_at is maintained by the database, not the API: correct whoever writes.
CREATE FUNCTION set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

CREATE TRIGGER products_set_updated_at
    BEFORE UPDATE ON products
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- REPLICA IDENTITY FULL: on UPDATE/DELETE the WAL includes the full row as it was "before"
-- the change (the "before" field of the Debezium event). With DEFAULT, a DELETE would only
-- carry the primary key and an UPDATE would have an empty "before".
-- Cost: every UPDATE/DELETE writes the whole old row to the WAL (more WAL, more traffic to
-- Kafka). The sink only needs before.id, so here it is for teaching purposes: in production
-- DEFAULT is usually kept unless some consumer needs the previous values.
ALTER TABLE products REPLICA IDENTITY FULL;

-- Least privilege
GRANT USAGE ON SCHEMA public TO app, debezium;
GRANT SELECT, INSERT, UPDATE, DELETE ON products TO app;
GRANT SELECT ON products TO debezium;   -- for the initial snapshot
