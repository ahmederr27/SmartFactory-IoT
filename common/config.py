import os
import logging
from datetime import datetime, timezone

from pymongo import MongoClient
from redis import Redis

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "factory.measurements.v1"
STREAM = "factory:measurements"
GROUP = "mongo-aggregation"
WINDOW = int(os.getenv("WINDOW_SECONDS", "60"))
INTERVAL = float(os.getenv("SENSOR_INTERVAL_SECONDS", "2"))
RETENTION = int(os.getenv("REDIS_RETENTION_SECONDS", "3600"))
MAX_STREAM = int(os.getenv("REDIS_MAX_STREAM_LENGTH", "200000"))
if WINDOW <= 0 or INTERVAL <= 0 or RETENTION <= 0 or MAX_STREAM <= 0:
    raise ValueError("Configuration temporelle ou capacité invalide")

mongo = MongoClient(os.getenv("MONGO_URL", "mongodb://localhost:27017"),
                    serverSelectionTimeoutMS=3000, tz_aware=True)
db = mongo[os.getenv("MONGO_DB", "smartfactory")]
redis = Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:16379/0"),
                       decode_responses=True, socket_timeout=5)

def utcnow():
    return datetime.now(timezone.utc)

def heartbeat(service):
    redis.set(f"factory:heartbeat:{service}", utcnow().isoformat(), ex=60)

