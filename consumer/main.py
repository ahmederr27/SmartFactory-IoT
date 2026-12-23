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
  redis.call('INCR', 'factory:audit:duplicates')
  return 0
end
if redis.call('XLEN', KEYS[3]) >= tonumber(ARGV[2]) then return -1 end
local clock = redis.call('TIME')
local second = clock[1]
local latency = tonumber(second)*1000 + tonumber(clock[2])/1000 - tonumber(ARGV[5])
local valid_latency = latency >= 0 and '1' or '0'
redis.call('XADD', KEYS[3], '*', 'event', ARGV[3], 'alerts', ARGV[4], 'latency_ms', tostring(latency), 'latency_valid', valid_latency, 'ml', ARGV[8])
local latest = redis.call('HGET', KEYS[4], 'timestamp')
if not latest or latest <= ARGV[6] then
  redis.call('HSET', KEYS[4], 'timestamp', ARGV[6], 'event', ARGV[3], 'alerts', ARGV[4], 'ml', ARGV[8])
end
redis.call('SET', KEYS[2], '1', 'EX', ARGV[7])
redis.call('SET', KEYS[1], ARGV[1])
redis.call('INCR', 'factory:metrics:consumed')
redis.call('INCR', 'factory:audit:accepted')
redis.call('HINCRBY', 'factory:audit:accepted_by_source', ARGV[9], 1)
local bucket = 'factory:rate:' .. second
redis.call('INCR', bucket)
redis.call('EXPIRE', bucket, 120)
if latency >= 0 then
  redis.call('INCRBYFLOAT', 'factory:metrics:latency_sum', latency)
  redis.call('INCRBYFLOAT', 'factory:audit:latency_sum', latency)
  redis.call('INCR', 'factory:audit:latency_samples')
  local latency_bucket = 'factory:latency:sum:' .. second
  local sample_bucket = 'factory:latency:count:' .. second
  redis.call('INCRBYFLOAT', latency_bucket, latency)
  redis.call('INCR', sample_bucket)
  redis.call('EXPIRE', latency_bucket, 120)
  redis.call('EXPIRE', sample_bucket, 120)
else
  redis.call('INCR', 'factory:audit:clock_skew')
end
if ARGV[4] ~= '[]' then
  redis.call('PUBLISH', 'factory:alerts', cjson.encode({event=cjson.decode(ARGV[3]), alerts=cjson.decode(ARGV[4])}))
end
return 1
"""
ingest = redis.register_script(INGEST)

INVALID = """
local previous = redis.call('GET', KEYS[1])
if previous and tonumber(previous) >= tonumber(ARGV[1]) then return 0 end
redis.call('XADD', 'factory:dead-letter', 'MAXLEN', '~', 1000, '*',
           'topic', ARGV[2], 'partition', ARGV[3], 'offset', ARGV[1],
           'error', ARGV[4], 'payload', ARGV[5], 'source', ARGV[6], 'received_at', ARGV[7])
redis.call('SET', KEYS[1], ARGV[1])
redis.call('INCR', 'factory:audit:invalid')
return 1
"""
invalid = redis.register_script(INVALID)

def handle(message, model=None):
    offset_key = f"factory:offset:{message.topic()}:{message.partition()}"
    try:
        event = Measurement.model_validate_json(message.value())
    except ValidationError as exc:
        header = dict(message.headers() or []).get("source")
        source = header.decode("utf-8", "replace")[:80] if header else "legacy_unspecified"
        invalid(keys=[offset_key], args=[message.offset(), message.topic(), message.partition(),
                str(exc)[:1000], (message.value() or b"")[:2000].decode("utf-8", "replace"),
                source, utcnow().isoformat()])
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
    result = ingest(keys=[offset_key, f"factory:seen:{event.event_id}", STREAM,
                          f"factory:latest:{event.machine_id}"],
                    args=[message.offset(), MAX_STREAM, event.model_dump_json(), json.dumps(alerts),
                          event.timestamp.timestamp()*1000, event.timestamp.isoformat(timespec="microseconds"),
                          RETENTION, json.dumps(ml), event.source])
    if result == -1:
        raise RedisError("Stream saturé, attente de l'agrégateur")

def run():
    redis.set("factory:audit:started_at", utcnow().isoformat(), nx=True)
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
