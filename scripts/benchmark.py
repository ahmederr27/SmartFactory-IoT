"""Progressive, bounded test of the actual pipeline."""
import argparse
import json
import time
from statistics import mean, median
from common.config import db, redis, STREAM
from producer.main import measure
from tests.test_pipeline import send, wait_for, call

def run(count, machine):
    events = [measure(machine, "normal", .1, source="benchmark") for _ in range(count)]
    ids = {str(event.event_id) for event in events}
    start = time.monotonic()
    send(events)
    delivery_seconds = time.monotonic()-start
    def collected():
        found = set()
        for document in db.aggregated_measurements.find({"event_ids":{"$in":list(ids)}},{"event_ids":1}):
            found.update(ids.intersection(document["event_ids"]))
        return found==ids
    wait_for(collected, 180)
    duration = time.monotonic()-start
    latencies = []
    for _, fields in redis.xrevrange(STREAM,count=20000):
        if json.loads(fields["event"])["event_id"] in ids and fields.get("latency_valid", "1") == "1":
            latencies.append(float(fields["latency_ms"]))
    return {"events":count,"kafka_delivery_seconds":round(delivery_seconds,3),
            "end_to_end_seconds":round(duration,3),"end_to_end_messages_per_second":round(count/duration,2),
            "latency_samples":len(latencies),"latency_mean_ms":round(mean(latencies),2) if latencies else None,
            "latency_median_ms":round(median(latencies),2) if latencies else None,
            "latency_max_ms":round(max(latencies),2) if latencies else None}

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--counts",nargs="+",type=int,default=[50,200,500])
    args=parser.parse_args()
    if any(not 1 <= count <= 10000 for count in args.counts):
        parser.error("Nombre de messages entre 1 et 10000")
    test_machine = call("POST", "/machines", {"name": "Banc de charge simulé", "type": "Moteur",
                        "zone": "Tests", "active": False}, 201)
    try:
        machine = db.machines.find_one({"_id": test_machine["id"]})
        for count in args.counts:
            print(json.dumps(run(count, machine)), flush=True)
    finally:
        call("DELETE", "/machines/"+test_machine["id"])
