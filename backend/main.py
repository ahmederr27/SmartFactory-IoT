import json
import re
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pymongo.errors import DuplicateKeyError, PyMongoError
from redis.exceptions import RedisError
from common.config import KAFKA, STREAM, GROUP, INTERVAL, db, redis, utcnow
from common.models import Machine, Worker, Part, SimulationCommand
from database.seed import seed
from backend.pipeline_metrics import kafka_snapshot, redis_snapshot, mongo_snapshot

@asynccontextmanager
async def lifespan(app):
    seed()
    yield

app = FastAPI(title="SmartFactory-IoT", version="1.0.0", description="API de supervision industrielle simulée.", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
                   allow_methods=["*"], allow_headers=["*"])

@app.exception_handler(PyMongoError)
@app.exception_handler(RedisError)
async def unavailable(request: Request, exc: Exception):
    return JSONResponse(status_code=503, content={"detail": "Service de données temporairement indisponible."})

def serialize(doc):
    return {"id": doc["_id"]} | {k: v for k, v in doc.items() if k != "_id"}

def get(collection, item_id):
    doc = collection.find_one({"_id": item_id})
    if not doc:
        raise HTTPException(404, "Élément introuvable")
    return doc

def list_items(collection, search, limit):
    query = {"name": {"$regex": re.escape(search), "$options": "i"}} if search else {}
    return [serialize(item) for item in collection.find(query).sort("name", 1).limit(limit)]

def validate_machine(data):
    if data.worker_id:
        get(db.workers, data.worker_id)
    if data.part_id:
        get(db.parts, data.part_id)

def create(collection, data, prefix):
    item_id = f"{prefix}-{uuid4().hex[:12]}"
    doc = data.model_dump() | {"_id": item_id, "simulated": True}
    try:
        collection.insert_one(doc)
    except DuplicateKeyError:
        raise HTTPException(409, "Référence déjà utilisée")
    return serialize(doc)

def update(collection, item_id, data):
    get(collection, item_id)
    try:
        collection.update_one({"_id": item_id}, {"$set": data.model_dump()})
    except DuplicateKeyError:
        raise HTTPException(409, "Référence déjà utilisée")
    return serialize(get(collection, item_id))

def delete(collection, item_id, field=None):
    get(collection, item_id)
    if field and db.machines.find_one({field: item_id}):
        raise HTTPException(409, "Élément associé à une machine")
    collection.delete_one({"_id": item_id})
    return {"deleted": item_id}

@app.get("/api/machines")
def machines(search: str = "", limit: int = Query(5000, ge=1, le=5000)):
    return list_items(db.machines, search, limit)

@app.get("/api/machines/{item_id}")
def machine(item_id: str):
    return serialize(get(db.machines, item_id))

@app.post("/api/machines", status_code=201)
def create_machine(data: Machine):
    validate_machine(data)
    return create(db.machines, data, "M")

@app.put("/api/machines/{item_id}")
def update_machine(item_id: str, data: Machine):
    validate_machine(data)
    return update(db.machines, item_id, data)

@app.delete("/api/machines/{item_id}")
def delete_machine(item_id: str):
    result = delete(db.machines, item_id)
    redis.delete(f"factory:latest:{item_id}")
    return result

@app.get("/api/workers")
def workers(search: str = "", limit: int = Query(5000, ge=1, le=5000)):
    return list_items(db.workers, search, limit)

@app.get("/api/workers/{item_id}")
def worker(item_id: str):
    return serialize(get(db.workers, item_id))

@app.post("/api/workers", status_code=201)
def create_worker(data: Worker):
    return create(db.workers, data, "W")

@app.put("/api/workers/{item_id}")
def update_worker(item_id: str, data: Worker):
    return update(db.workers, item_id, data)

@app.delete("/api/workers/{item_id}")
def delete_worker(item_id: str):
    return delete(db.workers, item_id, "worker_id")

@app.get("/api/parts")
def parts(search: str = "", limit: int = Query(5000, ge=1, le=5000)):
    return list_items(db.parts, search, limit)

@app.get("/api/parts/{item_id}")
def part(item_id: str):
    return serialize(get(db.parts, item_id))

@app.post("/api/parts", status_code=201)
def create_part(data: Part):
    return create(db.parts, data, "P")

@app.put("/api/parts/{item_id}")
def update_part(item_id: str, data: Part):
    return update(db.parts, item_id, data)

@app.delete("/api/parts/{item_id}")
def delete_part(item_id: str):
    return delete(db.parts, item_id, "part_id")

@app.get("/api/live")
def live(machine_id: str | None = None):
    query = {"_id": machine_id} if machine_id else {}
    items = list(db.machines.find(query).sort("_id", 1))
    pipeline = redis.pipeline(transaction=False)
    for item in items:
        pipeline.hgetall(f"factory:latest:{item['_id']}")
        pipeline.get(f"factory:simulation:{item['_id']}")
    values = pipeline.execute()
    result = []
    for index, item in enumerate(items):
        value, override = values[index*2:index*2+2]
        event = json.loads(value["event"]) if value else None
        alerts = json.loads(value["alerts"]) if value else []
        stale = event is None or (utcnow()-datetime.fromisoformat(event["timestamp"])).total_seconds() > max(10, INTERVAL*5)
        state = "inactive" if not item["active"] else "offline" if stale else "stopped" if event["status"] == "stopped" else "alert" if alerts else "running"
        ml = json.loads(value.get("ml", "null"))
        result.append({"machine": serialize(item), "measurement": event, "alerts": alerts, "state": state,
                       "ml": ml, "simulation": json.loads(override) if override else None})
    return result

@app.post("/api/simulation/{machine_id}", status_code=202)
def simulation(machine_id: str, command: SimulationCommand):
    machine = get(db.machines, machine_id)
    if not machine["active"]:
        raise HTTPException(409, "Activer la machine dans le catalogue avant de simuler un incident")
    now = utcnow()
    control = {"machine_id": machine_id, "scenario": command.scenario,
               "requested_at": now.isoformat(), "until": (now+timedelta(seconds=command.duration_seconds)).isoformat()}
    redis.set(f"factory:simulation:{machine_id}", json.dumps(control), ex=command.duration_seconds)
    return control

def aggregate(doc):
    count = doc["measurement_count"]
    ml_count = doc.get("ml_measurement_count", 0)
    return {k: v for k, v in serialize(doc).items() if k not in ("event_ids", "temperature_sum", "vibration_sum", "speed_sum", "energy_sum", "ml_score_sum")} | {
        "temperature_avg": doc["temperature_sum"]/count, "vibration_avg": doc["vibration_sum"]/count,
        "speed_avg": doc["speed_sum"]/count, "energy_avg": doc["energy_sum"]/count,
        "ml_score_avg": doc.get("ml_score_sum", 0)/ml_count if ml_count else None}

def period_query(machine_id, start, end, field):
    if start and start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    if end and end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    if start and end and start > end:
        raise HTTPException(422, "Période invalide")
    query = {field: {"$gte": start or utcnow()-timedelta(hours=24), "$lte": end or utcnow()}}
    if machine_id:
        query["machine_id"] = machine_id
    return query

@app.get("/api/history")
def history(machine_id: str | None = None, start: datetime | None = None, end: datetime | None = None,
            limit: int = Query(5000, ge=1, le=10000)):
    query = period_query(machine_id, start, end, "window_start")
    return [aggregate(doc) for doc in reversed(list(db.aggregated_measurements.find(query).sort("window_start", -1).limit(limit)))]

@app.get("/api/alerts")
def alerts(machine_id: str | None = None, severity: str | None = None, status: str | None = None, active: bool | None = None,
           start: datetime | None = None, end: datetime | None = None, limit: int = Query(200, ge=1, le=2000)):
    query = period_query(machine_id, start, end, "timestamp")
    if severity:
        query["severity"] = severity
    if status:
        query["status"] = status
    if active is not None:
        query["active"] = active
    documents = list(db.alerts.find(query, {"event_ids": 0}).sort("timestamp", -1).limit(limit))
    names = {m["_id"]: m["name"] for m in db.machines.find({"_id": {"$in": [doc["machine_id"] for doc in documents]}}, {"name": 1})}
    return [serialize_alert(doc) | {"machine_name": names.get(doc["machine_id"], doc.get("machine_name") or doc["machine_id"])} for doc in documents]

def serialize_alert(doc):
    result = {k: v for k, v in serialize(doc).items() if k != "event_ids"}
    result.setdefault("occurrence_count", 1)
    result.setdefault("first_detected_at", doc["timestamp"])
    result.setdefault("last_detected_at", doc["timestamp"])
    return result

@app.patch("/api/alerts/{item_id}/resolve")
def resolve(item_id: str):
    get(db.alerts, item_id)
    db.alerts.update_one({"_id": item_id, "status": "open"}, {"$set": {"status": "resolved", "resolved_at": utcnow(), "resolution_reason": "manual"}})
    return serialize_alert(get(db.alerts, item_id))

@app.get("/api/stats")
def stats(machine_id: str | None = None, start: datetime | None = None, end: datetime | None = None):
    query = period_query(machine_id, start, end, "window_start")
    report = list(db.aggregated_measurements.aggregate([
        {"$match": query}, {"$group": {"_id": "$machine_id", "produced": {"$sum": "$produced"},
          "machine_name": {"$max": "$machine_name"},
          "measures": {"$sum": "$measurement_count"}, "anomalies": {"$sum": "$anomaly_count"},
          "temperature_sum": {"$sum": "$temperature_sum"}, "speed_sum": {"$sum": "$speed_sum"},
          "ml_measurements": {"$sum": "$ml_measurement_count"}, "ml_anomalies": {"$sum": "$ml_anomaly_count"},
          "threshold_anomalies_scored": {"$sum": "$threshold_anomalies_scored"}}}]))
    total_count = sum(item["measures"] for item in report)
    return {"produced": sum(item["produced"] for item in report),
            "measurements": total_count, "anomalies": sum(item["anomalies"] for item in report),
            "ml_measurements": sum(item["ml_measurements"] for item in report),
            "ml_anomalies": sum(item["ml_anomalies"] for item in report),
            "threshold_anomalies_scored": sum(item["threshold_anomalies_scored"] for item in report),
            "temperature_avg": sum(item["temperature_sum"] for item in report)/total_count if total_count else None,
            "machines": [{"machine_id": item["_id"], "machine_name": item.get("machine_name"), "produced": item["produced"],
                          "measurements": item["measures"], "anomalies": item["anomalies"],
                          "speed_avg": item["speed_sum"]/item["measures"]} for item in report]}

@app.get("/api/health")
def health():
    services = {}
    for name, check in [("kafka", lambda: AdminClient({"bootstrap.servers": KAFKA}).list_topics(timeout=3)),
                        ("redis", redis.ping), ("mongo", lambda: db.command("ping"))]:
        start = time.monotonic()
        try:
            check()
            services[name] = {"status": "up", "check_ms": round((time.monotonic()-start)*1000, 2)}
        except Exception:
            services[name] = {"status": "down", "check_ms": None}
    return {"status": "up" if all(v["status"] == "up" for v in services.values()) else "degraded", "services": services}

@app.get("/api/pipeline")
def pipeline():
    result = health()
    try:
        result.update(redis_snapshot())
    except RedisError:
        result["metrics_unavailable"] = True
    try:
        result["kafka"] = kafka_snapshot()
        if "consumed" in result and result["kafka"]["committed_offsets"] is not None:
            result["kafka_redis_difference"] = result["kafka"]["committed_offsets"]-result["consumed"]
    except Exception:
        result["kafka"] = None
    try:
        result["mongo"] = mongo_snapshot()
        if "consumed" in result:
            result["redis_mongo_difference"] = result["consumed"]-result["mongo"]["measurements"]
    except PyMongoError:
        result["mongo"] = None
    return result
