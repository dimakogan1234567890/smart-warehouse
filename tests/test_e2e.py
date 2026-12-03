"""Integration checks against the actual Compose stack."""
import base64
import json
import os
import time
import unittest
import urllib.request
from datetime import datetime, timedelta, timezone
from uuid import uuid4

E2E = os.getenv("WAREHOUSE_E2E") == "1"
if E2E:
    from cassandra import ConsistencyLevel
    from cassandra.query import SimpleStatement
    from confluent_kafka import Consumer
    from app.broker import BOOTSTRAP, DLQ, SUBJECT, registry, producer, publish, TOPIC
    from app.storage import Store
    from app.wms import WMS, event


def wait(predicate, timeout=90):
    end, last = time.monotonic() + timeout, None
    while time.monotonic() < end:
        try:
            value = predicate()
            if value:
                return value
        except Exception as error:
            last = error
        time.sleep(0.5)
    raise AssertionError(f"Condition did not become true in {timeout}s; last error={last}")


@unittest.skipUnless(E2E, "Requires running Docker stack")
class IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.db, self.wms = Store(), WMS()
        self.product = "TEST-" + uuid4().hex[:12]
        self.base = datetime.now(timezone.utc)
        self.sequence = 0

    def tearDown(self):
        self.db.close()

    def send(self, kind, quantity=1, version=2, **fields):
        self.sequence += 1
        value = event(kind, product_id=self.product, zone_id="ZONE-A", quantity=quantity, **fields)
        value["timestamp"] = (self.base + timedelta(microseconds=self.sequence)).isoformat()
        self.wms.send(value, version)
        wait(lambda: self.db.processed(value["event_id"]))
        return value

    def check(self, available, reserved=0, zone="ZONE-A"):
        def matches():
            stocks = self.db.stock(self.product)
            row = next((r for r in stocks if r["zone_id"] == zone), None)
            reverse = self.db.read("SELECT * FROM inventory_by_zone WHERE zone_id=? AND product_id=?",
                                   (zone, self.product)).one()
            total = self.db.total(self.product)
            return (row and reverse and total and
                    (row["available_quantity"], row["reserved_quantity"]) == (available, reserved) and
                    reverse["available_quantity"] == available and reverse["reserved_quantity"] == reserved and
                    total["total_available"] == sum(r["available_quantity"] for r in stocks) and
                    total["total_reserved"] == sum(r["reserved_quantity"] for r in stocks))
        wait(matches)

    def test_base_cycle_and_all_views(self):
        self.send("PRODUCT_RECEIVED", 100)
        self.send("PRODUCT_RESERVED", 30)
        self.check(70, 30)
        self.send("PRODUCT_MOVED", 20, from_zone="ZONE-A", to_zone="ZONE-B")
        self.check(50, 30)
        self.check(20, zone="ZONE-B")
        self.send("PRODUCT_SHIPPED", 10)
        self.check(40, 30)
        order = "O-" + uuid4().hex
        self.send("ORDER_CREATED", order_id=order, items=[{
            "product_id": self.product, "zone_id": "ZONE-A", "quantity": 15}])
        self.check(25, 45)
        self.send("ORDER_COMPLETED", order_id=order)
        self.check(25, 30)
        self.assertEqual(self.db.order(order)["status"], "COMPLETED")
        self.send("PRODUCT_RELEASED", 10)
        self.check(35, 20)
        self.send("INVENTORY_COUNTED", 40)
        self.check(40, 20)

    def test_duplicate_after_newer_state(self):
        original = self.send("PRODUCT_RECEIVED", 50)
        self.send("PRODUCT_SHIPPED", 10)
        self.wms.send(original)
        # A following event is a barrier: duplicate must finish before this event.
        self.send("PRODUCT_RECEIVED", 1)
        self.check(41)

    def test_out_of_order(self):
        self.send("PRODUCT_RECEIVED", 100)
        self.send("PRODUCT_SHIPPED", 20)
        old = event("PRODUCT_RECEIVED", product_id=self.product, zone_id="ZONE-A", quantity=50,
                    timestamp=(self.base - timedelta(seconds=10)).isoformat())
        self.wms.send(old)
        row = wait(lambda: self.db.processed(old["event_id"]))
        self.assertEqual(row["outcome"], "STALE")
        self.check(80)

    def dlq_message(self, offset):
        reader = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "dlq-test-" + uuid4().hex,
                           "auto.offset.reset": "earliest", "enable.auto.commit": False})
        reader.subscribe([DLQ])
        try:
            end = time.monotonic() + 60
            while time.monotonic() < end:
                message = reader.poll(1)
                if message and not message.error():
                    payload = json.loads(message.value())
                    if payload["kafka_metadata"]["offset"] == offset:
                        return payload
        finally:
            reader.close()
        self.fail("Expected DLQ message not found")

    def test_dlq_then_valid_event(self):
        invalid = event("PRODUCT_SHIPPED", product_id=self.product, zone_id="ZONE-A", quantity=-5)
        receipt = self.wms.send(invalid)
        result = self.dlq_message(receipt["offset"])
        self.assertEqual(result["original_event"]["quantity"], -5)
        self.assertEqual(result["original_event"]["event_id"], invalid["event_id"])
        self.assertEqual(result["error_code"], "VALIDATION_ERROR")
        self.assertIn("-5", result["error_reason"])
        self.send("PRODUCT_RECEIVED", 12)
        self.check(12)

    def test_malformed_avro_preserves_raw_bytes(self):
        raw = b"not-an-avro-record"
        receipt = publish(producer(), TOPIC, raw, "warehouse")
        result = self.dlq_message(receipt["offset"])
        self.assertIsNone(result["original_event"])
        self.assertEqual(base64.b64decode(result["original_value_base64"]), raw)
        self.send("PRODUCT_RECEIVED", 1)
        self.check(1)

    def test_schema_v1_and_v2(self):
        self.send("PRODUCT_RECEIVED", 10, version=1)
        self.check(10)
        self.assertIsNone(self.db.stock(self.product)[0]["supplier_id"])
        self.send("PRODUCT_RECEIVED", 20, version=2, supplier_id="SUP-001")
        self.check(30)
        self.assertEqual(self.db.stock(self.product)[0]["supplier_id"], "SUP-001")
        # V1 still works after a V2 record was processed.
        self.product += "-v1"
        self.send("PRODUCT_RECEIVED", 5, version=1)
        self.check(5)
        self.assertIsNone(self.db.stock(self.product)[0]["supplier_id"])
        self.assertGreaterEqual(len(registry("GET", f"/subjects/{SUBJECT}/versions")), 2)

    def test_monitoring(self):
        self.send("PRODUCT_RECEIVED", 1)
        with urllib.request.urlopen("http://consumer:8000/health", timeout=25) as response:
            self.assertEqual(response.status, 200)
        def metrics_ready():
            with urllib.request.urlopen("http://consumer:8000/metrics", timeout=10) as response:
                text = response.read().decode()
            return all(name in text for name in (
                "consumer_lag{", "events_processed_total{", "event_processing_duration_seconds_bucket",
                "cassandra_write_errors_total"))
        wait(metrics_ready)

    @unittest.skipUnless(os.getenv("FAILOVER_TEST") == "1", "Node failure is controlled by run_tests.py")
    def test_failover_consistency_levels(self):
        self.send("PRODUCT_RECEIVED", 200)
        self.send("PRODUCT_SHIPPED", 50)
        self.check(150)
        query = "SELECT total_available FROM inventory_by_product WHERE product_id=%s"
        for level in (ConsistencyLevel.ONE, ConsistencyLevel.QUORUM):
            row = self.db.session.execute(SimpleStatement(query, consistency_level=level), (self.product,)).one()
            self.assertEqual(row["total_available"], 150)
        with self.assertRaises(Exception):
            self.db.session.execute(SimpleStatement(query, consistency_level=ConsistencyLevel.ALL),
                                    (self.product,), timeout=15)


@unittest.skipUnless(E2E and os.getenv("RESTART_PRODUCT"), "Consumer restart is controlled by run_tests.py")
class RestartTests(unittest.TestCase):
    def test_persisted_duplicate(self):
        product = os.environ["RESTART_PRODUCT"]
        wms, db = WMS(), Store()
        value = event("PRODUCT_RECEIVED", product_id=product, zone_id="ZONE-A", quantity=50,
                      event_id=product, timestamp="2026-01-01T12:00:00Z")
        try:
            wms.send(value)
            wait(lambda: db.processed(product))
            # Barrier guarantees the repeated record has been consumed.
            barrier = event("PRODUCT_RECEIVED", product_id=product + "-barrier-" + uuid4().hex[:4],
                            zone_id="ZONE-A", quantity=1)
            wms.send(barrier)
            wait(lambda: db.processed(barrier["event_id"]))
            self.assertEqual(db.total(product)["total_available"], 50)
        finally:
            db.close()
