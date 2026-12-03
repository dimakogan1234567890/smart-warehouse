"""Idempotent infrastructure initialization and CQL migrations."""
import json
import time

from confluent_kafka import KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

from app.broker import BOOTSTRAP, TOPIC, DLQ, SUBJECT, ROOT, registry, schema
from app.storage import Store


def initialize():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    futures = admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)
                                   for name in (TOPIC, DLQ)])
    for future in futures.values():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    metadata = admin.list_topics(timeout=10)
    if len(metadata.topics[TOPIC].partitions) != 1:
        raise RuntimeError("The state processor requires exactly one partition")
    registry("PUT", f"/config/{SUBJECT}", json={"compatibility": "BACKWARD"})
    registry("POST", f"/subjects/{SUBJECT}/versions", json={"schema": json.dumps(schema(1))})
    compatible = registry("POST", f"/compatibility/subjects/{SUBJECT}/versions/latest",
                          json={"schema": json.dumps(schema(2))})
    if not compatible["is_compatible"]:
        raise RuntimeError("V2 is not backward compatible")
    registry("POST", f"/subjects/{SUBJECT}/versions", json={"schema": json.dumps(schema(2))})

    db = Store(keyspace=None)
    try:
        db.session.execute("""CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication =
            {'class': 'NetworkTopologyStrategy', 'dc1': 3}""")
        db.session.set_keyspace("warehouse")
        for path in sorted((ROOT / "migrations").glob("*.cql")):
            for statement in path.read_text().split(";"):
                statement = statement.strip()
                if not statement:
                    continue
                if statement.startswith("ALTER TABLE"):
                    words = statement.split()
                    exists = db.read("SELECT column_name FROM system_schema.columns WHERE "
                                     "keyspace_name = ? AND table_name = ? AND column_name = ?",
                                     ("warehouse", words[2], words[4])).one()
                    if exists:
                        continue
                db.session.execute(statement)
            db.write("INSERT INTO schema_migrations (version) VALUES (?)", (path.name,))
        for zone in ("ZONE-A", "ZONE-B", "ZONE-C"):
            db.write("INSERT INTO zones (zone_id, capacity) VALUES (?, ?) IF NOT EXISTS", (zone, 1_000_000))
        db.health()
    finally:
        db.close()
    print("Topics, schemas V1/V2 and Cassandra migrations are ready", flush=True)


if __name__ == "__main__":
    for attempt in range(90):
        try:
            initialize()
            break
        except Exception as error:
            print(f"Initialization retry {attempt + 1}: {error}", flush=True)
            if attempt == 89:
                raise
            time.sleep(5)
