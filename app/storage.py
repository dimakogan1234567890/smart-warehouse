import json
import os
import time

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, FallthroughRetryPolicy
from cassandra.query import BatchStatement, BatchType, dict_factory


class Store:
    def __init__(self, keyspace="warehouse"):
        profile = ExecutionProfile(
            load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="dc1"),
            consistency_level=ConsistencyLevel.QUORUM,
            retry_policy=FallthroughRetryPolicy(), request_timeout=12,
            row_factory=dict_factory,
        )
        self.cluster = Cluster(os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(","),
                               execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=4)
        self.session = self.cluster.connect(keyspace)
        self.prepared = {}
        self.on_write_error = lambda: None

    def close(self):
        self.cluster.shutdown()

    def statement(self, query):
        if query not in self.prepared:
            self.prepared[query] = self.session.prepare(query)
        return self.prepared[query]

    def read(self, query, values=()):
        return self.session.execute(self.statement(query), values)

    def write(self, query, values=()):
        try:
            return self.session.execute(self.statement(query), values)
        except Exception:
            self.on_write_error()
            raise

    def health(self):
        self.read("SELECT value FROM state_meta WHERE name = ?", ("last_write_us",)).one()
        return True

    def stock(self, product):
        return list(self.read("SELECT * FROM inventory_by_product_zone WHERE product_id = ?", (product,)))

    def total(self, product):
        return self.read("SELECT * FROM inventory_by_product WHERE product_id = ?", (product,)).one()

    def order(self, order_id):
        result = self.read("SELECT * FROM orders WHERE order_id = ?", (order_id,)).one()
        if result:
            result["items"] = json.loads(result.pop("items_json"))
        return result

    def zone(self, zone):
        return self.read("SELECT * FROM zones WHERE zone_id = ?", (zone,)).one()

    def occupied(self, zone):
        row = self.read("SELECT * FROM zone_state WHERE zone_id = ?", (zone,)).one()
        return row["occupied_quantity"] if row else 0

    def journal(self, event_id):
        row = self.read("SELECT * FROM event_journal WHERE event_id = ?", (event_id,)).one()
        if row:
            row["plan"] = json.loads(row["plan"])
        return row

    def processed(self, event_id):
        return self.read("SELECT * FROM processed_events WHERE event_id = ?", (event_id,)).one()

    def next_timestamp(self):
        last = self.read("SELECT value FROM state_meta WHERE name = ?", ("last_write_us",)).one()
        return max(time.time_ns() // 1000, last["value"] + 1 if last else 0)

    def save_journal(self, event_id, digest, plan):
        query = self.statement(
            "INSERT INTO event_journal (event_id, payload_hash, plan) VALUES (?, ?, ?) IF NOT EXISTS")
        query.serial_consistency_level = ConsistencyLevel.SERIAL
        try:
            self.session.execute(query, (event_id, digest, json.dumps(plan, sort_keys=True)))
        except Exception:
            self.on_write_error()
            raise
        return self.journal(event_id)

    def apply(self, plan):
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        stamp = plan["write_timestamp"]

        def insert(table, record):
            columns = list(record)
            sql = (f"INSERT INTO {table} ({', '.join(columns)}) "
                   f"VALUES ({', '.join('?' for _ in columns)}) USING TIMESTAMP ?")
            batch.add(self.statement(sql), tuple(record.values()) + (stamp,))

        for r in plan["stocks"]:
            insert("inventory_by_product_zone", r)
            insert("inventory_by_zone", r)
        for r in plan["totals"]:
            insert("inventory_by_product", r)
        for r in plan["zones"]:
            insert("zone_state", r)
        if plan["order"]:
            order = dict(plan["order"])
            order["items_json"] = json.dumps(order.pop("items"))
            insert("orders", order)
        e, meta = plan["event"], plan["metadata"]
        insert("processed_events", {
            "event_id": e["event_id"], "event_type": e["event_type"], "outcome": plan["outcome"],
            "kafka_partition": meta["partition"], "kafka_offset": meta["offset"],
            "schema_version": meta["schema_version"],
        })
        for p in plan["products"]:
            insert("events_by_product_day", {
                "product_id": p, "event_day": e["timestamp"][:10], "timestamp_us": e["timestamp_us"],
                "event_id": e["event_id"], "event_type": e["event_type"],
                "outcome": plan["outcome"], "payload": json.dumps(e),
            })
        insert("state_meta", {"name": "last_write_us", "value": stamp})
        try:
            self.session.execute(batch)
        except Exception:
            self.on_write_error()
            raise
