"""Integration checks executed against the real Compose environment."""
import json
import os
import time
from uuid import uuid4
import httpx
from confluent_kafka import Producer
from common.config import KAFKA, TOPIC, STREAM, db, redis, utcnow
from producer.main import measure, SCENARIOS
from common.models import detect, Thresholds

API = "http://backend:8000/api"

def wait_for(predicate, timeout=90):
    deadline = time.monotonic()+timeout
    while time.monotonic()<deadline:
        value = predicate()
        if value:
            return value
        time.sleep(.25)
    raise AssertionError("Délai dépassé")

def send(events, invalid=False):
    producer = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
    errors = []
    for event in events:
        producer.produce(TOPIC, key=event.machine_id, value=event.model_dump_json(), headers={"source": event.source},
                         on_delivery=lambda err, msg: errors.append(str(err)) if err else None)
        producer.poll(0)
    if invalid:
        producer.produce(TOPIC, key="invalid-test", value=b"{invalid JSON", headers={"source": "integration_test"})
    assert producer.flush(30)==0 and not errors, errors

def call(method, path, body=None, expected=200):
    result = httpx.request(method, API+path, json=body, timeout=15)
    assert result.status_code==expected, (path, result.status_code, result.text)
    return result.json()

def run():
    assert call("GET","/health")["status"]=="up"
    assert call("GET","/machines")
    sample = db.machines.find_one({"active": True})
    expected = {"normal": [], "overheat": ["overheat"], "vibration": ["vibration"],
                "slowdown": ["slowdown"], "stop": ["stop"], "recovery": []}
    # Use the known demonstration thresholds so user edits do not invalidate this check.
    sample["thresholds"] = Thresholds().model_dump()
    sample["nominal_production"] = 36
    sample["nominal_speed"] = 1200
    for scenario in SCENARIOS:
        alarms = detect(measure(sample, scenario), Thresholds())
        assert [alarm["type"] for alarm in alarms] == expected[scenario]
    suffix = uuid4().hex[:8]
    worker = call("POST","/workers", {"name":"Test "+suffix,"role":"Technicien","shift":"Matin"},201)
    part = call("POST","/parts", {"name":"Test "+suffix,"reference":"TEST-"+suffix,"stock":4},201)
    machine = call("POST","/machines", {"name":"Test "+suffix,"type":"Moteur","zone":"Test",
                     "worker_id":worker["id"],"part_id":part["id"],"active":False},201)
    try:
        assert call("GET","/workers/"+worker["id"])["name"]==worker["name"]
        call("PUT","/workers/"+worker["id"],{"name":"Modifié "+suffix,"role":"Technicien","shift":"Nuit"})
        call("PUT","/parts/"+part["id"],{"name":"Test","reference":part["reference"],"stock":12})
        edited = call("PUT","/machines/"+machine["id"],{"name":machine["name"],"type":"Moteur","zone":"Test",
                      "worker_id":worker["id"],"part_id":part["id"],"active":False,
                      "thresholds":{"temperature":80,"vibration":6,"minimum_production":12}})
        call("DELETE","/workers/"+worker["id"],expected=409)
        call("POST","/parts",{"name":"Duplicate","reference":part["reference"],"stock":0},409)
        config = db.machines.find_one({"_id":machine["id"]})
        event = measure(config, "overheat", source="integration_test")
        previous_invalid = int(redis.get("factory:audit:invalid") or 0)
        previous_duplicate = int(redis.get("factory:audit:duplicates") or 0)
        send([event,event], invalid=True)
        event_id = str(event.event_id)
        latest = wait_for(lambda: redis.hget(f"factory:latest:{machine['id']}","event"))
        assert json.loads(latest)["event_id"]==event_id
        assert any(json.loads(fields["event"])["event_id"]==event_id for _,fields in redis.xrevrange(STREAM,count=200))
        record=wait_for(lambda: db.aggregated_measurements.find_one({"event_ids":event_id}))
        assert record["measurement_count"]==1
        alert=wait_for(lambda: db.alerts.find_one({"event_ids":event_id,"type":"overheat"}))
        assert alert["severity"]=="critical"
        assert alert["occurrence_count"]==1
        assert wait_for(lambda: int(redis.get("factory:audit:invalid") or 0)>previous_invalid)
        assert wait_for(lambda: int(redis.get("factory:audit:duplicates") or 0)>previous_duplicate)
        assert redis.xrevrange("factory:dead-letter",count=1)[0][1]["source"] == "integration_test"
        live = call("GET","/live?machine_id="+machine["id"])[0]
        assert live["measurement"]["event_id"]==event_id
        assert call("GET","/history?machine_id="+machine["id"])[0]["temperature_avg"]==event.temperature
        assert call("GET","/stats?machine_id="+machine["id"])["measurements"]==1
        repeated = measure(config, "overheat", source="integration_test")
        send([repeated, repeated])
        grouped = wait_for(lambda: db.alerts.find_one({"_id": alert["_id"], "event_ids": str(repeated.event_id)}))
        assert grouped["occurrence_count"] == 2 and grouped["status"] == "open"
        assert grouped["first_detected_at"] <= grouped["last_detected_at"]
        assert call("PATCH","/alerts/"+alert["_id"]+"/resolve")["status"]=="resolved"
        third = measure(config, "overheat", source="integration_test")
        send([third])
        acknowledged = wait_for(lambda: db.alerts.find_one({"_id": alert["_id"], "event_ids": str(third.event_id)}))
        assert acknowledged["status"] == "resolved" and acknowledged["active"] and acknowledged["occurrence_count"] == 3
        recovery = measure(config, "recovery", source="integration_test")
        send([recovery])
        assert wait_for(lambda: db.alerts.find_one({"_id": alert["_id"], "active": False}))
        recurrent = measure(config, "overheat", source="integration_test")
        send([recurrent])
        new_incident = wait_for(lambda: db.alerts.find_one({"event_ids": str(recurrent.event_id), "type": "overheat"}))
        assert new_incident["_id"] != alert["_id"] and new_incident["occurrence_count"] == 1
        send([measure(config, "recovery", source="integration_test")])
        assert wait_for(lambda: db.alerts.find_one({"_id": new_incident["_id"], "status": "resolved", "resolution_reason": "recovery"}))
        print("PASS regroupement, doublon UUID, résolution manuelle persistante, reprise et récidive")
        pipeline = call("GET","/pipeline")
        assert pipeline["consumed"]>0
        audit = pipeline["audit"]
        assert audit["handled"] == audit["accepted"] + audit["duplicates"] + audit["invalid"]
        assert pipeline["kafka"]["lag"] >= 0 and pipeline["mongo"]["measurements"] > 0
        assert audit["accepted_by_source"]["integration_test"] >= 1
        assert audit["latency_samples"] + audit["clock_skew"] == audit["accepted"]
        if os.getenv("ML_ENABLED", "true").lower() == "true":
            # A supervised threshold alert and an unsupervised prediction may disagree.
            ml = live["ml"]
            assert isinstance(ml["score"], (int, float))
            assert ml["anomaly"] == (ml["score"] > 0) or abs(ml["score"]) <= 1e-6
            assert record["ml_measurement_count"] == 1
            assert record["ml_anomaly_count"] == int(ml["anomaly"])
            assert pipeline["ml_evaluation"]["test_samples"] == 600
            # The held-out evaluation detects the simulated stop scenario reliably.
            stopped = measure(config, "stop", source="integration_test")
            send([stopped])
            stopped_id = str(stopped.event_id)
            def stopped_score():
                latest = redis.hgetall(f"factory:latest:{machine['id']}")
                if latest and json.loads(latest["event"])["event_id"] == stopped_id:
                    return json.loads(latest["ml"])
                return None
            stopped_ml = wait_for(stopped_score)
            assert stopped_ml["anomaly"] and stopped_ml["score"] > 0
            stop_incident = wait_for(lambda: db.alerts.find_one({"event_ids": stopped_id, "type": "stop"}))
            send([measure(config, "recovery", source="integration_test")])
            assert wait_for(lambda: db.alerts.find_one({"_id": stop_incident["_id"], "active": False}))
            print("PASS Isolation Forest, score temps réel, agrégat ML, évaluation simulée")
        print("PASS health, CRUD, contraintes, Kafka, Redis Stream, latest, surchauffe, déduplication, DLQ, MongoDB, stats, résolution")
        print(json.dumps({"event_id":event_id,"machine_id":machine["id"],"temperature":event.temperature,"aggregate_id":record["_id"]},ensure_ascii=False))
    finally:
        call("DELETE","/machines/"+machine["id"])
        call("DELETE","/parts/"+part["id"])
        call("DELETE","/workers/"+worker["id"])

if __name__=="__main__":
    run()
