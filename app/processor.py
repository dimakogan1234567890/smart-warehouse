import hashlib
import json

from app.domain import build_plan, require, validate


def process(raw, metadata, db):
    event = validate(raw)
    digest = hashlib.sha256(json.dumps(event, sort_keys=True).encode()).hexdigest()
    saved = db.journal(event["event_id"])
    duplicate = False
    if saved is None:
        plan = build_plan(event, db)
        plan.update(event=event, metadata=metadata, write_timestamp=db.next_timestamp())
        saved = db.save_journal(event["event_id"], digest, plan)
    else:
        duplicate = db.processed(event["event_id"]) is not None
    require(saved["payload_hash"] == digest, "event_id already used for a different payload")
    # Even a visible processed marker can belong to a partially acknowledged batch.
    # Reapply its saved absolute values at their original Cassandra timestamps.
    db.apply(saved["plan"])
    return "DUPLICATE" if duplicate else saved["plan"]["outcome"]
