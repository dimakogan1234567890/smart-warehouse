"""Avro with Confluent's wire format: magic byte, schema ID, record."""
import io
import json
import os
import struct
from pathlib import Path

import requests
from confluent_kafka import Producer
from fastavro import parse_schema, schemaless_reader, schemaless_writer

from app.domain import InvalidEvent

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = "warehouse-events"
DLQ = TOPIC + "-dlq"
GROUP = "warehouse-state-consumer"
SUBJECT = TOPIC + "-value"
ROOT = Path(__file__).resolve().parents[1]


def registry(method, path, **kwargs):
    response = requests.request(method, REGISTRY + path, timeout=10, **kwargs)
    response.raise_for_status()
    return response.json()


def schema(version):
    return json.loads((ROOT / "schemas" / f"warehouse-v{version}.avsc").read_text())


class Codec:
    def __init__(self):
        self.writers = {}
        self.ids = {}

    def encode(self, event, version=2):
        if version not in (1, 2):
            raise InvalidEvent("Schema version must be 1 or 2")
        if version == 1 and event.get("supplier_id") is not None:
            raise InvalidEvent("supplier_id requires schema V2")
        if version not in self.ids:
            self.ids[version] = registry("POST", f"/subjects/{SUBJECT}",
                                         json={"schema": json.dumps(schema(version))})["id"]
        writer = parse_schema(schema(version))
        stream = io.BytesIO(struct.pack(">BI", 0, self.ids[version]))
        stream.seek(5)
        schemaless_writer(stream, writer, event)
        return stream.getvalue()

    def decode(self, raw):
        if not raw or len(raw) < 5 or raw[0] != 0:
            raise InvalidEvent("Invalid Avro wire header")
        schema_id = struct.unpack(">I", raw[1:5])[0]
        if schema_id not in self.writers:
            try:
                definition = json.loads(registry("GET", f"/schemas/ids/{schema_id}")["schema"])
            except requests.HTTPError as error:
                if error.response.status_code == 404:
                    raise InvalidEvent(f"Unknown schema ID: {schema_id}") from error
                raise
            names = {field["name"] for field in definition.get("fields", [])}
            if definition.get("name") != "WarehouseEvent":
                raise InvalidEvent("Unexpected Avro record")
            self.writers[schema_id] = (parse_schema(definition), 2 if "supplier_id" in names else 1)
        writer, version = self.writers[schema_id]
        try:
            stream = io.BytesIO(raw[5:])
            event = schemaless_reader(stream, writer)
            if stream.read():
                raise ValueError("Trailing bytes")
        except Exception as error:
            raise InvalidEvent(f"Invalid Avro payload: {error}") from error
        # Explicit handling of both writer versions, preserving all original fields.
        normalized = dict(event)
        if version == 1:
            normalized["supplier_id"] = None
        return normalized, event, version, schema_id


def producer():
    return Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True,
                     "acks": "all", "delivery.timeout.ms": 30000})


def publish(client, topic, value, key):
    delivered = []
    client.produce(topic, key=key, value=value,
                   on_delivery=lambda error, message: delivered.append((error, message)))
    if client.flush(35) or not delivered:
        raise RuntimeError("Kafka delivery timeout")
    error, message = delivered[0]
    if error:
        raise RuntimeError(str(error))
    return {"partition": message.partition(), "offset": message.offset()}
