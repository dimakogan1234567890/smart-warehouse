import base64
import json
import logging
import signal
import threading
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient

from app.broker import BOOTSTRAP, TOPIC, DLQ, GROUP, Codec, producer, publish
from app.domain import InvalidEvent
from app.monitoring import serve, lag_loop, PROCESSED, OUTCOMES, DURATION, WRITE_ERRORS
from app.processor import process
from app.storage import Store

log = logging.getLogger("warehouse")


def dead_letter(client, message, original, error):
    envelope = {
        "original_event": original,
        "original_value_base64": base64.b64encode(message.value() or b"").decode(),
        "original_value_is_null": message.value() is None,
        "original_key_base64": base64.b64encode(message.key() or b"").decode(),
        "original_headers": [(k, None if v is None else base64.b64encode(v).decode())
                             for k, v in (message.headers() or [])],
        "error_reason": str(error), "error_code": "VALIDATION_ERROR",
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {"topic": message.topic(), "partition": message.partition(),
                           "offset": message.offset(), "timestamp": message.timestamp()},
    }
    return publish(client, DLQ, json.dumps(envelope).encode(),
                   f"{message.topic()}:{message.partition()}:{message.offset()}")


def handle(message, db, codec, dlq):
    original = None
    event = {}
    try:
        event, original, version, _ = codec.decode(message.value())
        outcome = process(event, {"partition": message.partition(), "offset": message.offset(),
                                  "schema_version": version}, db)
    except InvalidEvent as error:
        dead_letter(dlq, message, original, error)
        outcome = "DLQ"
        log.warning("DLQ: %s", error)
    return event, outcome


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stopping = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopping.set())
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    state = {"db": None, "ready": False}

    def health():
        if not state["ready"] or state["db"] is None:
            return False
        admin.list_topics(timeout=3)
        return state["db"].health()

    server = serve(8000, health)
    db = Store()
    state["db"] = db
    db.on_write_error = WRITE_ERRORS.inc
    client = Consumer({
        "bootstrap.servers": BOOTSTRAP, "group.id": GROUP,
        "group.instance.id": "warehouse-single-writer",
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000,
        "session.timeout.ms": 30000,
    })
    codec, dlq = Codec(), producer()
    threading.Thread(target=lag_loop, daemon=True).start()
    try:
        metadata = client.list_topics(TOPIC, timeout=10).topics[TOPIC]
        if len(metadata.partitions) != 1:
            raise RuntimeError("Exactly one partition is required for the single writer")
        client.subscribe([TOPIC])
        state["ready"] = True
        while not stopping.is_set():
            message = client.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            started = time.monotonic()
            while not stopping.is_set():
                try:
                    event, outcome = handle(message, db, codec, dlq)
                    # A failed DLQ publish or Cassandra write cannot reach this commit.
                    client.commit(message=message, asynchronous=False)
                    state["ready"] = True
                    OUTCOMES.labels(outcome).inc()
                    if outcome == "APPLIED":
                        PROCESSED.labels(event["event_type"]).inc()
                    DURATION.observe(time.monotonic() - started)
                    log.info("event_id=%s event_type=%s partition=%s offset=%s outcome=%s",
                             event.get("event_id"), event.get("event_type"),
                             message.partition(), message.offset(), outcome)
                    break
                except Exception:
                    state["ready"] = False
                    log.exception("No commit; retry partition=%s offset=%s", message.partition(), message.offset())
                    # Exit before max.poll.interval; Docker restarts at the uncommitted record.
                    if time.monotonic() - started > 120:
                        raise
                    stopping.wait(3)
    finally:
        state["ready"] = False
        client.close()
        db.close()
        server.shutdown()


if __name__ == "__main__":
    main()
