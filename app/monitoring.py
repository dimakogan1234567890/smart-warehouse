import json
import logging
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka import Consumer, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from app.broker import BOOTSTRAP, GROUP, TOPIC

LAG = Gauge("consumer_lag", "Latest minus committed offset", ["partition"])
PROCESSED = Counter("events_processed_total", "Successfully applied events", ["event_type"])
OUTCOMES = Counter("events_outcome_total", "Event outcomes", ["outcome"])
DURATION = Histogram("event_processing_duration_seconds", "Time until processing succeeds")
WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed Cassandra write attempts")
LAG_OK = Gauge("lag_collection_success", "Last Kafka lag collection succeeded")


def serve(port, health):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/metrics":
                status, content, body = 200, CONTENT_TYPE_LATEST, generate_latest()
            elif self.path == "/health":
                try:
                    ok = health()
                except Exception:
                    ok = False
                status, content = (200 if ok else 503), "application/json"
                body = json.dumps({"status": "ok" if ok else "unavailable"}).encode()
            else:
                status, content, body = 404, "text/plain", b"Not found"
            self.send_response(status)
            self.send_header("Content-Type", content)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def lag_loop():
    # This client never subscribes: it does not join or rebalance the worker group.
    probe = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP,
                      "enable.auto.commit": False, "enable.auto.offset.store": False})
    while True:
        try:
            topic = probe.list_topics(TOPIC, timeout=5).topics[TOPIC]
            if topic.error:
                raise RuntimeError(topic.error)
            partitions = [TopicPartition(TOPIC, p) for p in topic.partitions]
            for committed in probe.committed(partitions, timeout=5):
                low, high = probe.get_watermark_offsets(committed, timeout=5, cached=False)
                offset = committed.offset if committed.offset >= 0 else low
                LAG.labels(str(committed.partition)).set(max(0, high - offset))
            LAG_OK.set(1)
        except Exception:
            LAG_OK.set(0)
            logging.exception("Lag collection failed")
        time.sleep(5)


if __name__ == "__main__":
    serve(8001, lambda: LAG_OK._value.get() == 1)
    lag_loop()
