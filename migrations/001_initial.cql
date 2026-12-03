CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY);
CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text, zone_id text, available_quantity bigint, reserved_quantity bigint,
    manual_reserved bigint, last_timestamp bigint, PRIMARY KEY (product_id, zone_id)
);
CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text, product_id text, available_quantity bigint, reserved_quantity bigint,
    manual_reserved bigint, last_timestamp bigint, PRIMARY KEY (zone_id, product_id)
);
CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text PRIMARY KEY, total_available bigint, total_reserved bigint, last_timestamp bigint
);
CREATE TABLE IF NOT EXISTS orders (
    order_id text PRIMARY KEY, status text, items_json text, last_timestamp bigint
);
CREATE TABLE IF NOT EXISTS zones (zone_id text PRIMARY KEY, capacity bigint);
CREATE TABLE IF NOT EXISTS zone_state (zone_id text PRIMARY KEY, occupied_quantity bigint);
CREATE TABLE IF NOT EXISTS state_meta (name text PRIMARY KEY, value bigint);
CREATE TABLE IF NOT EXISTS event_journal (event_id text PRIMARY KEY, payload_hash text, plan text);
CREATE TABLE IF NOT EXISTS processed_events (
    event_id text PRIMARY KEY, event_type text, outcome text,
    kafka_partition int, kafka_offset bigint, schema_version int
);
CREATE TABLE IF NOT EXISTS events_by_product_day (
    product_id text, event_day text, timestamp_us bigint, event_id text,
    event_type text, outcome text, payload text,
    PRIMARY KEY ((product_id, event_day), timestamp_us, event_id)
) WITH CLUSTERING ORDER BY (timestamp_us DESC, event_id ASC);
