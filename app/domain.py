"""Deterministic warehouse transitions, without infrastructure dependencies."""
from collections import defaultdict
from copy import deepcopy
from datetime import datetime, timezone

TYPES = {
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
}
MAX_ITEMS = 8


class InvalidEvent(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise InvalidEvent(message)


def identifier(value, name):
    require(isinstance(value, str) and 0 < len(value) <= 128, f"Invalid {name}")
    return value


def quantity(value, allow_zero=False):
    require(type(value) is int and (0 if allow_zero else 1) <= value <= 1_000_000_000,
            f"Invalid quantity: {value}")
    return value


def validate(raw):
    require(isinstance(raw, dict), "Event must be an object")
    e = deepcopy(raw)
    identifier(e.get("event_id"), "event_id")
    require(isinstance(e.get("event_type"), str) and e["event_type"] in TYPES, "Unknown event_type")
    try:
        dt = datetime.fromisoformat(e["timestamp"].replace("Z", "+00:00"))
        require(dt.tzinfo is not None, "timestamp must contain timezone")
        dt = dt.astimezone(timezone.utc)
        delta = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
        e["timestamp_us"] = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        raise InvalidEvent("Invalid timestamp; ISO 8601 with timezone required") from error
    e["timestamp"] = dt.isoformat()
    e.setdefault("supplier_id", None)
    if e["supplier_id"] is not None:
        identifier(e["supplier_id"], "supplier_id")
    kind = e["event_type"]
    if kind.startswith("ORDER_"):
        identifier(e.get("order_id"), "order_id")
        if kind == "ORDER_CREATED":
            items = e.get("items")
            require(isinstance(items, list) and 0 < len(items) <= MAX_ITEMS,
                    f"Order must contain 1..{MAX_ITEMS} items")
            for item in items:
                require(isinstance(item, dict), "Invalid order item")
                identifier(item.get("product_id"), "product_id")
                identifier(item.get("zone_id"), "zone_id")
                quantity(item.get("quantity"))
    else:
        identifier(e.get("product_id"), "product_id")
        quantity(e.get("quantity"), kind == "INVENTORY_COUNTED")
        if kind == "PRODUCT_MOVED":
            identifier(e.get("from_zone"), "from_zone")
            identifier(e.get("to_zone"), "to_zone")
            require(e["from_zone"] != e["to_zone"], "Move requires different zones")
        else:
            identifier(e.get("zone_id"), "zone_id")
    return e


def build_plan(e, db):
    """Build absolute values from a snapshot read by the single writer."""
    kind, ts = e["event_type"], e["timestamp_us"]
    order = db.order(e["order_id"]) if kind.startswith("ORDER_") else None
    if kind == "ORDER_COMPLETED":
        require(order is not None, "Order does not exist")
        items = order["items"]
    elif kind == "ORDER_CREATED":
        items = e["items"]
    else:
        items = [{"product_id": e["product_id"]}]
    products = sorted({item["product_id"] for item in items})
    plan = {"stocks": [], "totals": [], "zones": [], "order": None,
            "products": products, "outcome": "APPLIED"}
    totals = {p: db.total(p) for p in products}
    if any(t and ts <= t["last_timestamp"] for t in totals.values()) or (
            order and ts <= order["last_timestamp"]):
        plan["outcome"] = "STALE"
        return plan
    if kind == "ORDER_CREATED":
        require(order is None, "Order already exists")
    if kind == "ORDER_COMPLETED":
        require(order["status"] == "CREATED", "Order already completed")

    stocks = {p: {r["zone_id"]: deepcopy(r) for r in db.stock(p)} for p in products}
    before = deepcopy(stocks)
    touched = set()

    def row(product, zone):
        touched.add((product, zone))
        return stocks[product].setdefault(zone, {
            "product_id": product, "zone_id": zone, "available_quantity": 0,
            "reserved_quantity": 0, "manual_reserved": 0, "supplier_id": None,
            "last_timestamp": ts,
        })

    if kind.startswith("ORDER_"):
        merged = defaultdict(int)
        for item in items:
            merged[item["product_id"], item["zone_id"]] += item["quantity"]
        for (product, zone), count in merged.items():
            r = row(product, zone)
            if kind == "ORDER_CREATED":
                r["available_quantity"] -= count
                r["reserved_quantity"] += count
            else:
                r["reserved_quantity"] -= count
        plan["order"] = {"order_id": e["order_id"], "items": items,
                         "status": "CREATED" if kind == "ORDER_CREATED" else "COMPLETED",
                         "last_timestamp": ts}
    else:
        p, q = e["product_id"], e["quantity"]
        r = row(p, e["from_zone"] if kind == "PRODUCT_MOVED" else e["zone_id"])
        if kind == "PRODUCT_RECEIVED":
            r["available_quantity"] += q
            r["supplier_id"] = e["supplier_id"]
        elif kind == "PRODUCT_SHIPPED":
            r["available_quantity"] -= q
        elif kind == "PRODUCT_MOVED":
            r["available_quantity"] -= q
            row(p, e["to_zone"])["available_quantity"] += q
        elif kind == "PRODUCT_RESERVED":
            r["available_quantity"] -= q
            r["reserved_quantity"] += q
            r["manual_reserved"] += q
        elif kind == "PRODUCT_RELEASED":
            require(r["manual_reserved"] >= q, "Cannot release stock reserved by an order")
            r["reserved_quantity"] -= q
            r["manual_reserved"] -= q
            r["available_quantity"] += q
        elif kind == "INVENTORY_COUNTED":
            r["available_quantity"] = q

    zone_changes = defaultdict(int)
    for product, zone in sorted(touched):
        r = stocks[product][zone]
        require(r["available_quantity"] >= 0 and r["reserved_quantity"] >= 0,
                f"Insufficient stock: {product}/{zone}")
        old = before[product].get(zone, {"available_quantity": 0, "reserved_quantity": 0})
        zone_changes[zone] += (r["available_quantity"] + r["reserved_quantity"]
                               - old["available_quantity"] - old["reserved_quantity"])
        r["last_timestamp"] = ts
        plan["stocks"].append(r)
    for p in products:
        plan["totals"].append({
            "product_id": p, "last_timestamp": ts,
            "total_available": sum(r["available_quantity"] for r in stocks[p].values()),
            "total_reserved": sum(r["reserved_quantity"] for r in stocks[p].values()),
        })
    for zone, change in sorted(zone_changes.items()):
        definition, occupied = db.zone(zone), db.occupied(zone)
        require(definition is not None, f"Unknown zone: {zone}")
        occupied += change
        require(0 <= occupied <= definition["capacity"], f"Zone capacity exceeded: {zone}")
        plan["zones"].append({"zone_id": zone, "occupied_quantity": occupied})
    return plan
