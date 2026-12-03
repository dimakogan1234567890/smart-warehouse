import argparse
import json
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

from app.broker import Codec, TOPIC, producer, publish


def event(kind, **fields):
    return {"event_id": str(uuid4()), "event_type": kind,
            "timestamp": datetime.now(timezone.utc).isoformat(), **fields}


class WMS:
    def __init__(self):
        self.client, self.codec = producer(), Codec()
        self.lock = threading.Lock()

    def send(self, value, version=2):
        with self.lock:
            payload = self.codec.encode(value, version)
            result = publish(self.client, TOPIC, payload, "warehouse")
        return {"event_id": value["event_id"], **result}


def demo(wms):
    suffix = uuid4().hex[:8]
    product, order = f"SKU-{suffix}", f"ORDER-{suffix}"
    base = datetime.now(timezone.utc)
    steps = [
        ("PRODUCT_RECEIVED", {"quantity": 100}),
        ("PRODUCT_RESERVED", {"quantity": 30}),
        ("PRODUCT_MOVED", {"quantity": 20, "from_zone": "ZONE-A", "to_zone": "ZONE-B"}),
        ("PRODUCT_SHIPPED", {"quantity": 10}),
        ("ORDER_CREATED", {"order_id": order,
                           "items": [{"product_id": product, "zone_id": "ZONE-A", "quantity": 15}]}),
        ("ORDER_COMPLETED", {"order_id": order}),
    ]
    for i, (kind, fields) in enumerate(steps):
        value = event(kind, product_id=product, zone_id="ZONE-A", **fields)
        value["timestamp"] = (base + timedelta(microseconds=i)).isoformat()
        wms.send(value)
    print(json.dumps({"product_id": product, "order_id": order,
                      "expected": {"ZONE-A": {"available": 25, "reserved": 30},
                                   "ZONE-B": {"available": 20, "reserved": 0},
                                   "total_available": 45, "total_reserved": 30}}, indent=2))


def serve(wms):
    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, value):
            body = json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            self.reply(200 if self.path == "/health" else 404,
                       {"service": "WMS", "status": "running"})

        def do_POST(self):
            if self.path != "/events":
                self.reply(404, {"error": "Not found"})
                return
            try:
                size = int(self.headers.get("Content-Length", 0))
                if not 0 < size <= 65536:
                    raise ValueError("Event body must be 1..65536 bytes")
                value = json.loads(self.rfile.read(size))
                version = int(self.headers.get("X-Schema-Version", "2"))
                self.reply(202, wms.send(value, version))
            except (ValueError, KeyError, TypeError) as error:
                self.reply(400, {"error": str(error)})
            except Exception as error:
                self.reply(503, {"error": str(error)})

    ThreadingHTTPServer(("0.0.0.0", 8082), Handler).serve_forever()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["serve", "send", "demo", "burst"], nargs="?", default="serve")
    parser.add_argument("--type", default="PRODUCT_RECEIVED")
    parser.add_argument("--product", default="SKU-001")
    parser.add_argument("--zone", default="ZONE-A")
    parser.add_argument("--quantity", type=int, default=100)
    parser.add_argument("--from-zone")
    parser.add_argument("--to-zone")
    parser.add_argument("--order")
    parser.add_argument("--items", help="JSON array of order lines")
    parser.add_argument("--file", help="JSON file with the full event")
    parser.add_argument("--id")
    parser.add_argument("--timestamp")
    parser.add_argument("--version", type=int, choices=[1, 2], default=2)
    parser.add_argument("--supplier")
    parser.add_argument("--count", type=int, default=100)
    args = parser.parse_args()
    wms = WMS()
    if args.command == "serve":
        serve(wms)
    elif args.command == "demo":
        demo(wms)
    elif args.command == "burst":
        if not 1 <= args.count <= 10000:
            parser.error("--count must be 1..10000")
        batch = uuid4().hex[:8]
        for i in range(args.count):
            wms.send(event("PRODUCT_RECEIVED", product_id=f"BURST-{batch}-{i}",
                           zone_id=args.zone, quantity=1))
        print(f"Published {args.count} events")
    else:
        if args.file:
            with open(args.file, encoding="utf-8") as source:
                value = json.load(source)
        else:
            value = event(args.type, product_id=args.product, zone_id=args.zone,
                          quantity=args.quantity, from_zone=args.from_zone, to_zone=args.to_zone,
                          order_id=args.order, items=json.loads(args.items) if args.items else [],
                          supplier_id=args.supplier)
            if args.id:
                value["event_id"] = args.id
            if args.timestamp:
                value["timestamp"] = args.timestamp
        print(json.dumps(wms.send(value, args.version)))


if __name__ == "__main__":
    main()
