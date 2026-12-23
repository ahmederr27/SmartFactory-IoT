"""Group threshold violations into episodes and preserve old alert documents."""
from collections import defaultdict
from datetime import timedelta
import logging

from pymongo import UpdateOne
from common.config import INTERVAL, db, utcnow

log = logging.getLogger(__name__)
LEGACY_ARCHIVE = db.alert_occurrences_archive


def incident_indexes():
    db.alerts.create_index([("machine_id", 1), ("type", 1)], unique=True,
                           partialFilterExpression={"active": True}, name="one_active_incident")
    db.alerts.create_index("event_ids", name="incident_event_ids")


def migrate_legacy_alerts():
    """Copy original documents before replacing them with grouped historical episodes.

    A gap is an approximation for old documents, whose recovery events were not recorded.
    Every original document, including its resolution status, remains in the archive.
    """
    legacy = {"event_id": {"$exists": True}, "occurrence_count": {"$exists": False}}
    if not db.alerts.find_one(legacy, {"_id": 1}):
        return
    gap = timedelta(seconds=max(10, 3 * INTERVAL))
    originals = list(db.alerts.find(legacy))
    for start in range(0, len(originals), 500):
        batch = originals[start:start + 500]
        LEGACY_ARCHIVE.bulk_write([
            UpdateOne({"_id": doc["_id"]}, {"$setOnInsert": {k: v for k, v in doc.items() if k != "_id"}}, upsert=True)
            for doc in batch
        ], ordered=False)

    groups = defaultdict(list)
    for doc in LEGACY_ARCHIVE.find().sort([("machine_id", 1), ("type", 1), ("timestamp", 1), ("_id", 1)]):
        groups[(doc["machine_id"], doc["type"])].append(doc)

    operations = []
    for (machine_id, kind), documents in groups.items():
        episodes = []
        for doc in documents:
            if not episodes or doc["timestamp"] - episodes[-1][-1]["timestamp"] > gap:
                episodes.append([])
            episodes[-1].append(doc)
        for episode in episodes:
            first, last = episode[0], episode[-1]
            event_ids = list(dict.fromkeys(doc["event_id"] for doc in episode))
            incident_id = f"incident:{first['event_id']}:{kind}"
            record = {
                "machine_id": machine_id, "type": kind, "message": last["message"],
                "severity": last["severity"], "status": last["status"], "active": False,
                "first_detected_at": first["timestamp"], "last_detected_at": last["timestamp"],
                "timestamp": last["timestamp"], "occurrence_count": len(event_ids),
                "event_ids": event_ids, "temperature": last.get("temperature"),
                "vibration": last.get("vibration"), "scenario": last.get("scenario"),
                "simulated": True, "legacy_grouped": True,
            }
            if last.get("resolved_at"):
                record["resolved_at"] = last["resolved_at"]
                record["resolution_reason"] = "manual"
            operations.append(UpdateOne({"_id": incident_id}, {"$setOnInsert": record}, upsert=True))
    for start in range(0, len(operations), 500):
        db.alerts.bulk_write(operations[start:start + 500], ordered=False)

    # Only remove originals whose exact documents were archived and grouped.
    for start in range(0, len(originals), 500):
        ids = [doc["_id"] for doc in originals[start:start + 500]]
        if LEGACY_ARCHIVE.count_documents({"_id": {"$in": ids}}) != len(ids):
            raise RuntimeError("Archive des anciennes alertes incomplète")
        db.alerts.delete_many(legacy | {"_id": {"$in": ids}})
    db.metadata.update_one({"_id": "incident_migration_v1"}, {"$set": {
        "archived_count": LEGACY_ARCHIVE.count_documents({}),
        "historical_incidents": len(operations), "gap_seconds": gap.total_seconds(),
        "completed_at": utcnow(),
    }}, upsert=True)
    log.info("Migration : %s alertes originales archivées, %s groupes historiques", len(originals), len(operations))


def record_incidents(event, alerts):
    """Process a measurement in stream order, with idempotent occurrence updates."""
    event_id = str(event.event_id)
    kinds = [alert["type"] for alert in alerts]
    # A recovered condition ends the episode. A manual acknowledgement remains
    # resolved while the condition continues, and is never reopened by repeats.
    recovered = {"machine_id": event.machine_id, "active": True,
                 "type": {"$nin": kinds}, "last_detected_at": {"$lte": event.timestamp}}
    db.alerts.update_many(recovered | {"status": "open"},
                          {"$set": {"active": False, "status": "resolved",
                                    "resolved_at": event.timestamp, "recovered_at": event.timestamp,
                                    "resolution_reason": "recovery"}})
    db.alerts.update_many(recovered | {"status": "resolved"},
                          {"$set": {"active": False, "recovered_at": event.timestamp}})

    for alert in alerts:
        identity = {"machine_id": event.machine_id, "type": alert["type"]}
        if db.alerts.find_one(identity | {"event_ids": event_id}, {"_id": 1}):
            continue
        current = db.alerts.find_one(identity | {"active": True})
        details = {"temperature": event.temperature, "vibration": event.vibration,
                   "scenario": event.scenario, "last_source": event.source}
        if current:
            update = {"$inc": {"occurrence_count": 1}, "$addToSet": {"event_ids": event_id},
                      "$min": {"first_detected_at": event.timestamp},
                      "$max": {"last_detected_at": event.timestamp, "timestamp": event.timestamp}}
            if event.timestamp >= current["last_detected_at"]:
                update["$set"] = details
            db.alerts.update_one({"_id": current["_id"], "event_ids": {"$ne": event_id}}, update)
        else:
            incident_id = f"incident:{event_id}:{alert['type']}"
            db.alerts.update_one({"_id": incident_id}, {"$setOnInsert": alert | identity | details | {
                "machine_name": event.machine_name,
                "first_detected_at": event.timestamp, "last_detected_at": event.timestamp,
                "timestamp": event.timestamp, "occurrence_count": 1, "event_ids": [event_id],
                "active": True, "status": "open", "simulated": True,
            }}, upsert=True)
