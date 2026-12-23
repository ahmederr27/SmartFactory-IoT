"""Read-only snapshots of the three stages, with explicit counter scopes."""
import json
from datetime import datetime, timezone

from confluent_kafka import Consumer, TopicPartition
from common.config import KAFKA, TOPIC, GROUP, STREAM, db, redis


def kafka_snapshot():
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "redis-ingestion",
                         "enable.auto.commit": False, "enable.auto.offset.store": False})
    try:
        metadata = consumer.list_topics(TOPIC, timeout=3).topics[TOPIC]
        if metadata.error:
            raise RuntimeError(str(metadata.error))
        partitions = [TopicPartition(TOPIC, number) for number in sorted(metadata.partitions)]
        committed = consumer.committed(partitions, timeout=3)
        rows = []
        for partition, checkpoint in zip(partitions, committed):
            low, high = consumer.get_watermark_offsets(partition, timeout=3, cached=False)
            offset = checkpoint.offset if checkpoint.offset >= 0 and not checkpoint.error else None
            rows.append({"partition": partition.partition, "low": low, "end": high,
                         "committed": offset, "lag": max(0, high-max(low, offset if offset is not None else low))})
        return {"partitions": rows, "end_offsets": sum(row["end"] for row in rows),
                "committed_offsets": sum(row["committed"] for row in rows) if all(row["committed"] is not None for row in rows) else None,
                "retained": sum(row["end"]-row["low"] for row in rows),
                "lag": sum(row["lag"] for row in rows)}
    finally:
        consumer.close()


def redis_snapshot():
    metric_keys = ["factory:metrics:produced", "factory:metrics:consumed",
                   "factory:audit:accepted", "factory:audit:duplicates",
                   "factory:audit:invalid", "factory:audit:latency_sum",
                   "factory:audit:latency_samples", "factory:audit:clock_skew"]
    with redis.pipeline() as pipe:
        pipe.mget(metric_keys)
        pipe.hgetall("factory:audit:accepted_by_source")
        pipe.get("factory:audit:started_at")
        pipe.mget(["factory:metrics:producer_ack:simulator", "factory:metrics:producer_ack:manual_demo"])
        values, by_source, started_at, producer_acks = pipe.execute()
    produced, consumed, accepted, duplicates, invalid = [int(value or 0) for value in values[:5]]
    latency_sum, samples, clock_skew = float(values[5] or 0), int(values[6] or 0), int(values[7] or 0)
    now = int(redis.time()[0])
    seconds = list(range(now-60, now))
    counts = redis.mget([f"factory:rate:{second}" for second in seconds])
    recent_sums = redis.mget([f"factory:latency:sum:{second}" for second in seconds])
    recent_samples = sum(int(n or 0) for n in redis.mget([f"factory:latency:count:{second}" for second in seconds]))
    groups = redis.xinfo_groups(STREAM) if redis.exists(STREAM) else []
    group = next((item for item in groups if item["name"] == GROUP), {})
    diagnostics = []
    for entry_id, fields in redis.xrevrange("factory:dead-letter", count=5):
        diagnostics.append({"id": entry_id, "partition": fields.get("partition"), "offset": fields.get("offset"),
                            "source": fields.get("source", "legacy_unspecified"),
                            "received_at": fields.get("received_at") or datetime.fromtimestamp(int(entry_id.split("-")[0])/1000, timezone.utc).isoformat(),
                            "payload": fields.get("payload", "")[:200], "error": fields.get("error", "")[:500],
                            "matches_test_payload": fields.get("payload") == "{invalid JSON"})
    return {"produced": produced, "consumed": consumed,
            "latency_ms": latency_sum/samples if samples else None,
            "latency_recent_ms": sum(float(value or 0) for value in recent_sums)/recent_samples if recent_samples else None,
            "latency_recent_samples": recent_samples,
            "messages_per_second": sum(int(count or 0) for count in counts)/60,
            "stream_length": redis.xlen(STREAM), "pending": group.get("pending", 0),
            "lag": group.get("lag"), "dead_letter": redis.xlen("factory:dead-letter"),
            "diagnostics": diagnostics,
            "audit": {"started_at": started_at, "accepted": accepted,
                      "duplicates": duplicates, "invalid": invalid, "handled": accepted+duplicates+invalid,
                      "latency_samples": samples, "clock_skew": clock_skew,
                      "historical_accepted": consumed-accepted,
                      "producer_ack": {source: int(value or 0) for source, value in zip(("simulator", "manual_demo"), producer_acks)},
                      "accepted_by_source": {key: int(value) for key, value in by_source.items()}},
            "heartbeats": {name: redis.get(f"factory:heartbeat:{name}") for name in ("producer", "consumer", "aggregation")},
            "ml_evaluation": json.loads(redis.get("factory:ml:evaluation") or "null")}


def mongo_snapshot():
    measurements = next(db.aggregated_measurements.aggregate([
        {"$group": {"_id": None, "measurements": {"$sum": "$measurement_count"}, "windows": {"$sum": 1}}}
    ]), {"measurements": 0, "windows": 0})
    incidents = next(db.alerts.aggregate([
        {"$match": {"occurrence_count": {"$exists": True}}},
        {"$group": {"_id": None, "incidents": {"$sum": 1}, "occurrences": {"$sum": "$occurrence_count"},
                    "open": {"$sum": {"$cond": [{"$eq": ["$status", "open"]}, 1, 0]}},
                    "active": {"$sum": {"$cond": [{"$eq": ["$active", True]}, 1, 0]}}}}
    ]), {"incidents": 0, "occurrences": 0, "open": 0, "active": 0})
    return {k: v for k, v in (measurements | incidents).items() if k != "_id"} | {
        "legacy_archived": db.alert_occurrences_archive.count_documents({}),
        "legacy_remaining": db.alerts.count_documents({"occurrence_count": {"$exists": False}})}
