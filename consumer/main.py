import json
import logging
import os
import time

from confluent_kafka import Consumer, KafkaError
from pydantic import ValidationError
from redis.exceptions import RedisError
from pymongo.errors import PyMongoError
from common.config import KAFKA, TOPIC, STREAM, MAX_STREAM, RETENTION, db, redis, utcnow, heartbeat
from common.models import Measurement, Thresholds, detect

log = logging.getLogger("consumer")
# Redis executes this script atomically; offsets are recorded only with a durable append.
INGEST = """
local previous = redis.call('GET', KEYS[1])
if previous and tonumber(previous) >= tonumber(ARGV[1]) then return 0 end
if redis.call('EXISTS', KEYS[2]) == 1 then
  redis.call('SET', KEYS[1], ARGV[1])
  return 0
end
if redis.call('XLEN', KEYS[3]) >= tonumber(ARGV[2]) then return -1 end
redis.call('XADD', KEYS[3], '*', 'event', ARGV[3], 'alerts', ARGV[4], 'latency_ms', ARGV[5], 'ml', ARGV[8])
local latest = redis.call('HGET', KEYS[4], 'timestamp')
if not latest or latest <= ARGV[6] then
  redis.call('HSET', KEYS[4], 'timestamp', ARGV[6], 'event', ARGV[3], 'alerts', ARGV[4], 'ml', ARGV[8])
end
redis.call('SET', KEYS[2], '1', 'EX', ARGV[7])
redis.call('SET', KEYS[1], ARGV[1])
redis.call('INCR', 'factory:metrics:consumed')
local second = redis.call('TIME')[1]
local bucket = 'factory:rate:' .. second
redis.call('INCR', bucket)
redis.call('EXPIRE', bucket, 120)
redis.call('INCRBYFLOAT', 'factory:metrics:latency_sum', ARGV[5])
if ARGV[4] ~= '[]' then redis.call('PUBLISH', 'factory:alerts', ARGV[3]) end
return 1
"""
ingest = redis.register_script(INGEST)

def handle(message, model=None):
    offset_key = f"factory:offset:{message.topic()}:{message.partition()}"
    try:
        event = Measurement.model_validate_json(message.value())
    except ValidationError as exc:
        # Keep bounded diagnostic information for invalid messages.
        redis.xadd("factory:dead-letter", {"topic": message.topic(), "partition": message.partition(),
                   "offset": message.offset(), "error": str(exc)[:1000],
                   "payload": (message.value() or b"")[:2000].decode("utf-8", "replace")}, maxlen=1000)
        log.warning("Message invalide : partition=%s offset=%s", message.partition(), message.offset())
        return
    machine = db.machines.find_one({"_id": event.machine_id},
                                   {"thresholds": 1, "nominal_speed": 1, "nominal_production": 1})
    thresholds = Thresholds.model_validate(machine["thresholds"] if machine else {})
    alerts = detect(event, thresholds)
    ml = None
    if model is not None and machine:
        from machine_learning.model import score
        ml = score(model, event, machine)
    latency = max(0, (utcnow()-event.timestamp).total_seconds()*1000)
    result = ingest(keys=[offset_key, f"factory:seen:{event.event_id}", STREAM,
                          f"factory:latest:{event.machine_id}"],
                    args=[message.offset(), MAX_STREAM, event.model_dump_json(), json.dumps(alerts),
                          latency, event.timestamp.isoformat(timespec="microseconds"), RETENTION, json.dumps(ml)])
    if result == -1:
        raise RedisError("Stream saturé, attente de l'agrégateur")

def run():
    model = None
    if os.getenv("ML_ENABLED", "true").lower() == "true":
        from machine_learning.model import load_or_train
        bundle = load_or_train()
        model = bundle["model"]
        redis.set("factory:ml:evaluation", json.dumps(bundle["report"]))
        log.info("Isolation Forest chargé : %s exemples d'entraînement", bundle["report"]["training_samples"])
    else:
        redis.delete("factory:ml:evaluation")
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "redis-ingestion",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False,
                         "max.poll.interval.ms": 300000})
    consumer.subscribe([TOPIC])
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                try:
                    heartbeat("consumer")
                except RedisError:
                    pass
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    log.warning("Kafka : %s", message.error())
                continue
            started = time.monotonic()
            while True:
                try:
                    handle(message, model)
                    break
                except (RedisError, PyMongoError) as exc:
                    log.warning("Ingestion en attente : %s", exc)
                    time.sleep(2)
                    # Restart before the group poll deadline, replaying uncommitted offsets.
                    if time.monotonic() - started > 240:
                        raise
            consumer.commit(message=message, asynchronous=False)
            try:
                heartbeat("consumer")
            except RedisError:
                pass
    finally:
        consumer.close()

if __name__ == "__main__":
    run()
