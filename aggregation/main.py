import json
import logging
import time
from datetime import datetime, timezone

from pymongo.errors import DuplicateKeyError, PyMongoError
from redis.exceptions import RedisError, ResponseError
from common.config import STREAM, GROUP, WINDOW, RETENTION, MAX_STREAM, db, redis, heartbeat
from common.models import Measurement
from database.seed import indexes

log = logging.getLogger("aggregation")
CONSUMER = "aggregator-1"

def persist(event, alerts, ml=None):
    epoch = int(event.timestamp.timestamp()) // WINDOW * WINDOW
    window_start = datetime.fromtimestamp(epoch, timezone.utc)
    key = f"{event.machine_id}:{WINDOW}:{epoch}"
    event_id = str(event.event_id)
    # One atomic update per event; the event IDs protect against Redis replay.
    query = {"_id": key, "event_ids": {"$ne": event_id}}
    update = {
        "$setOnInsert": {"machine_id": event.machine_id, "window_start": window_start,
                         "window_seconds": WINDOW, "simulated": True},
        "$inc": {"temperature_sum": event.temperature, "vibration_sum": event.vibration,
                 "speed_sum": event.speed, "energy_sum": event.energy, "produced": event.produced,
                 "measurement_count": 1, "anomaly_count": int(bool(alerts))},
        "$min": {"temperature_min": event.temperature},
        "$max": {"temperature_max": event.temperature, "vibration_max": event.vibration},
        "$addToSet": {"event_ids": event_id}
    }
    if ml is not None:
        update["$inc"].update({"ml_measurement_count": 1, "ml_anomaly_count": int(ml["anomaly"]),
                               "ml_score_sum": ml["score"], "threshold_anomalies_scored": int(bool(alerts))})
    try:
        db.aggregated_measurements.update_one(query, update, upsert=True)
    except DuplicateKeyError:
        if not db.aggregated_measurements.find_one({"_id": key, "event_ids": event_id}, {"_id": 1}):
            raise
    for alert in alerts:
        db.alerts.update_one({"_id": f"{event_id}:{alert['type']}"},
                             {"$setOnInsert": alert | {"event_id": event_id, "machine_id": event.machine_id,
                             "timestamp": event.timestamp, "status": "open", "simulated": True,
                             "temperature": event.temperature, "vibration": event.vibration,
                             "scenario": event.scenario}}, upsert=True)

def process(entries):
    for stream_id, fields in entries:
        event = Measurement.model_validate_json(fields["event"])
        persist(event, json.loads(fields["alerts"]), json.loads(fields.get("ml", "null")))
        # Ack only after both aggregate and alert writes succeed.
        redis.xack(STREAM, GROUP, stream_id)

def trim():
    group = next(item for item in redis.xinfo_groups(STREAM) if item["name"] == GROUP)
    pending = redis.xpending(STREAM, GROUP)
    if pending["pending"]:
        safe_id = pending["min"]
    else:
        milliseconds, sequence = map(int, group["last-delivered-id"].split("-"))
        safe_id = f"{milliseconds}-{sequence+1}"
    age_id = f"{max(0, int(time.time()*1000)-RETENTION*1000)}-0"
    def parts(value):
        return tuple(map(int, value.split("-")))
    limit = min(safe_id, age_id, key=parts)
    if redis.xlen(STREAM) >= MAX_STREAM * .8:
        limit = safe_id
    redis.xtrim(STREAM, minid=limit, approximate=False)

def run():
    indexes()
    try:
        redis.xgroup_create(STREAM, GROUP, id="0-0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise
    while True:
        try:
            # A stable consumer name recovers its pending messages before new ones.
            pending = redis.xreadgroup(GROUP, CONSUMER, {STREAM: "0"}, count=100)
            if pending and pending[0][1]:
                process(pending[0][1])
            else:
                incoming = redis.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=100, block=1000)
                for _, entries in incoming:
                    process(entries)
            trim()
            heartbeat("aggregation")
        except (RedisError, PyMongoError) as exc:
            log.warning("Reprise agrégation dans 2 s : %s", exc)
            time.sleep(2)

if __name__ == "__main__":
    run()
