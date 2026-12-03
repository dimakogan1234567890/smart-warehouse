import json
import unittest
from copy import deepcopy
from datetime import datetime, timedelta, timezone

from app.domain import InvalidEvent
from app.processor import process


class MemoryStore:
    """Fault-injecting repository with Cassandra's last-write-wins timestamps."""
    def __init__(self):
        self.data, self.stamps, self.plans = {}, {}, {}
        self.clock, self.fail_after = 0, None

    def row(self, table, key):
        return deepcopy(self.data.get((table, key)))

    def stock(self, product):
        return [deepcopy(r) for (t, _), r in self.data.items()
                if t == "stock" and r["product_id"] == product]

    def total(self, p):
        return self.row("total", p)

    def order(self, o):
        return self.row("order", o)

    def zone(self, zone):
        return {"capacity": 1000} if zone in ("ZONE-A", "ZONE-B") else None

    def occupied(self, zone):
        return (self.row("zone", zone) or {}).get("occupied_quantity", 0)

    def journal(self, key):
        return deepcopy(self.plans.get(key))

    def processed(self, key):
        return self.row("done", key)

    def next_timestamp(self):
        self.clock += 1
        return self.clock

    def save_journal(self, key, digest, plan):
        self.plans.setdefault(key, {"payload_hash": digest, "plan": deepcopy(plan)})
        return self.journal(key)

    def apply(self, plan):
        changes = [("done", plan["event"]["event_id"], {"outcome": plan["outcome"]})]
        for r in plan["stocks"]:
            changes.extend([("stock", (r["product_id"], r["zone_id"]), r),
                            ("by_zone", (r["zone_id"], r["product_id"]), r)])
        changes += [("total", r["product_id"], r) for r in plan["totals"]]
        changes += [("zone", r["zone_id"], r) for r in plan["zones"]]
        if plan["order"]:
            changes.append(("order", plan["order"]["order_id"], plan["order"]))
        for i, (table, key, row) in enumerate(changes):
            if self.fail_after == i:
                self.fail_after = None
                raise TimeoutError("Injected partial batch")
            if plan["write_timestamp"] >= self.stamps.get((table, key), -1):
                self.data[table, key] = deepcopy(row)
                self.stamps[table, key] = plan["write_timestamp"]


class WarehouseTests(unittest.TestCase):
    def setUp(self):
        self.db = MemoryStore()
        self.sequence = 0

    def event(self, kind, quantity=1, **fields):
        self.sequence += 1
        return {"event_id": f"e{self.sequence}", "event_type": kind,
                "timestamp": (datetime(2026, 1, 1, tzinfo=timezone.utc)
                              + timedelta(seconds=self.sequence)).isoformat(),
                "product_id": "P", "zone_id": "ZONE-A", "quantity": quantity, **fields}

    def apply(self, kind, quantity=1, **fields):
        return self.send(self.event(kind, quantity, **fields))

    def send(self, value):
        return process(value, {"partition": 0, "offset": self.sequence, "schema_version": 2}, self.db)

    def stock(self, zone="ZONE-A", product="P"):
        row = self.db.row("stock", (product, zone))
        return row["available_quantity"], row["reserved_quantity"]

    def test_full_cycle(self):
        self.apply("PRODUCT_RECEIVED", 100)
        self.apply("PRODUCT_RESERVED", 30)
        self.assertEqual(self.stock(), (70, 30))
        self.apply("PRODUCT_MOVED", 20, from_zone="ZONE-A", to_zone="ZONE-B")
        self.assertEqual(self.stock(), (50, 30))
        self.assertEqual(self.stock("ZONE-B"), (20, 0))
        self.apply("PRODUCT_SHIPPED", 10)
        self.apply("ORDER_CREATED", order_id="O", items=[{
            "product_id": "P", "zone_id": "ZONE-A", "quantity": 15}])
        self.assertEqual(self.stock(), (25, 45))
        self.apply("ORDER_COMPLETED", order_id="O")
        self.assertEqual(self.stock(), (25, 30))
        self.assertEqual(self.db.total("P")["total_available"], 45)
        self.assertEqual(self.db.order("O")["status"], "COMPLETED")
        self.assertEqual(self.db.occupied("ZONE-A"), 55)

    def test_release_and_count(self):
        self.apply("PRODUCT_RECEIVED", 100)
        self.apply("PRODUCT_RESERVED", 30)
        self.apply("PRODUCT_RELEASED", 10)
        self.assertEqual(self.stock(), (80, 20))
        self.apply("INVENTORY_COUNTED", 0)
        self.assertEqual(self.stock(), (0, 20))
        self.assertEqual(self.db.occupied("ZONE-A"), 20)

    def test_duplicate_after_newer_event_cannot_roll_back(self):
        first = self.event("PRODUCT_RECEIVED", 100)
        self.send(first)
        self.apply("PRODUCT_SHIPPED", 20)
        self.assertEqual(self.send(first), "DUPLICATE")
        self.assertEqual(self.stock(), (80, 0))
        self.assertEqual(self.db.total("P")["total_available"], 80)

    def test_same_id_different_payload_rejected(self):
        value = self.event("PRODUCT_RECEIVED", 50)
        self.send(value)
        value["quantity"] = 100
        with self.assertRaises(InvalidEvent):
            self.send(value)
        self.assertEqual(self.stock(), (50, 0))

    def test_out_of_order(self):
        self.apply("PRODUCT_RECEIVED", 100, timestamp="2026-01-01T12:00:00Z")
        self.apply("PRODUCT_SHIPPED", 20, timestamp="2026-01-01T12:05:00Z")
        self.assertEqual(self.apply("PRODUCT_RECEIVED", 50, timestamp="2026-01-01T12:02:00Z"), "STALE")
        self.assertEqual(self.stock(), (80, 0))

    def test_equal_timestamp_is_stale(self):
        self.apply("PRODUCT_RECEIVED", 100, timestamp="2026-01-01T12:00:00Z")
        self.assertEqual(self.apply("PRODUCT_SHIPPED", 20, timestamp="2026-01-01T12:00:00Z"), "STALE")
        self.assertEqual(self.stock(), (100, 0))

    def test_invalid_quantity_and_insufficient_stock(self):
        for q in (-5, 0, True, 1.5):
            with self.subTest(quantity=q), self.assertRaises(InvalidEvent):
                self.apply("PRODUCT_RECEIVED", q)
        with self.assertRaises(InvalidEvent):
            self.apply("PRODUCT_SHIPPED", 10)
        self.assertEqual(self.db.data, {})

    def test_capacity_and_unknown_zone(self):
        for zone, q in (("ZONE-X", 1), ("ZONE-A", 1001)):
            with self.subTest(zone=zone), self.assertRaises(InvalidEvent):
                self.apply("PRODUCT_RECEIVED", q, zone_id=zone)
        self.assertEqual(self.db.data, {})

    def test_failed_move_does_not_change_source(self):
        self.apply("PRODUCT_RECEIVED", 10)
        with self.assertRaises(InvalidEvent):
            self.apply("PRODUCT_MOVED", 5, from_zone="ZONE-A", to_zone="ZONE-X")
        self.assertEqual(self.stock(), (10, 0))

    def test_multi_product_order_and_merged_lines(self):
        self.apply("PRODUCT_RECEIVED", 40)
        self.apply("PRODUCT_RECEIVED", 20, product_id="Q")
        self.apply("ORDER_CREATED", order_id="O", items=[
            {"product_id": "P", "zone_id": "ZONE-A", "quantity": 10},
            {"product_id": "P", "zone_id": "ZONE-A", "quantity": 5},
            {"product_id": "Q", "zone_id": "ZONE-A", "quantity": 7}])
        self.assertEqual(self.stock(), (25, 15))
        self.assertEqual(self.stock(product="Q"), (13, 7))
        self.apply("ORDER_COMPLETED", order_id="O")
        self.assertEqual(self.stock(), (25, 0))
        self.assertEqual(self.stock(product="Q"), (13, 0))

    def test_insufficient_order_has_no_partial_reservation(self):
        self.apply("PRODUCT_RECEIVED", 10)
        with self.assertRaises(InvalidEvent):
            self.apply("ORDER_CREATED", order_id="O", items=[
                {"product_id": "P", "zone_id": "ZONE-A", "quantity": 5},
                {"product_id": "Q", "zone_id": "ZONE-A", "quantity": 5}])
        self.assertEqual(self.stock(), (10, 0))
        self.assertIsNone(self.db.order("O"))

    def test_order_reservation_cannot_be_released_manually(self):
        self.apply("PRODUCT_RECEIVED", 10)
        self.apply("ORDER_CREATED", order_id="O", items=[
            {"product_id": "P", "zone_id": "ZONE-A", "quantity": 5}])
        with self.assertRaises(InvalidEvent):
            self.apply("PRODUCT_RELEASED", 5)
        self.assertEqual(self.stock(), (5, 5))

    def test_order_cannot_complete_twice(self):
        self.apply("PRODUCT_RECEIVED", 10)
        self.apply("ORDER_CREATED", order_id="O", items=[
            {"product_id": "P", "zone_id": "ZONE-A", "quantity": 5}])
        self.apply("ORDER_COMPLETED", order_id="O")
        with self.assertRaises(InvalidEvent):
            self.apply("ORDER_COMPLETED", order_id="O")
        self.assertEqual(self.stock(), (5, 0))

    def test_supplier_default_and_v2(self):
        self.apply("PRODUCT_RECEIVED", 10)
        self.assertIsNone(self.db.row("stock", ("P", "ZONE-A"))["supplier_id"])
        self.apply("PRODUCT_RECEIVED", 5, supplier_id="SUP-1")
        self.assertEqual(self.db.row("stock", ("P", "ZONE-A"))["supplier_id"], "SUP-1")

    def test_recovery_after_visible_marker_and_partial_batch(self):
        value = self.event("PRODUCT_RECEIVED", 100)
        self.db.fail_after = 2
        with self.assertRaises(TimeoutError):
            self.send(value)
        self.assertIsNotNone(self.db.processed(value["event_id"]))
        self.assertIsNone(self.db.total("P"))
        # A new processing attempt uses only durable repository data.
        self.send(json.loads(json.dumps(value)))
        self.assertEqual(self.stock(), (100, 0))
        self.assertEqual(self.db.total("P")["total_available"], 100)
        self.assertEqual(self.db.row("by_zone", ("ZONE-A", "P"))["available_quantity"], 100)
        self.assertEqual(self.db.occupied("ZONE-A"), 100)

    def test_recovery_before_first_batch_mutation(self):
        value = self.event("PRODUCT_RECEIVED", 100)
        self.db.fail_after = 0
        with self.assertRaises(TimeoutError):
            self.send(value)
        self.assertEqual(self.send(value), "APPLIED")
        self.assertEqual(self.stock(), (100, 0))

    def test_all_denormalized_views_match(self):
        self.apply("PRODUCT_RECEIVED", 100)
        self.apply("PRODUCT_MOVED", 35, from_zone="ZONE-A", to_zone="ZONE-B")
        for zone, expected in (("ZONE-A", 65), ("ZONE-B", 35)):
            self.assertEqual(self.db.row("by_zone", (zone, "P"))["available_quantity"], expected)
            self.assertEqual(self.stock(zone), (expected, 0))
        self.assertEqual(self.db.total("P")["total_available"], 100)

    def test_timestamp_requires_timezone(self):
        with self.assertRaises(InvalidEvent):
            self.apply("PRODUCT_RECEIVED", 1, timestamp="2026-01-01T12:00:00")


if __name__ == "__main__":
    unittest.main()
