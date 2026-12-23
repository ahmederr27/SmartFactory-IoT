"""Read-only reconciliation. Pause the simulator to obtain a stable snapshot."""
import json
import math
import time
from datetime import datetime

from backend.pipeline_metrics import kafka_snapshot, mongo_snapshot, redis_snapshot
from common.config import STREAM, redis


def run():
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        kafka, cache, mongo = kafka_snapshot(), redis_snapshot(), mongo_snapshot()
        if kafka["lag"] == 0 and cache["lag"] == 0 and cache["pending"] == 0 and cache["consumed"] == mongo["measurements"]:
            break
        time.sleep(.5)
    else:
        raise AssertionError("Flux non stabilisé. Vérifier les retards Kafka et Redis.")

    audit = cache["audit"]
    assert sum(audit["accepted_by_source"].values()) == audit["accepted"]
    assert audit["handled"] == audit["accepted"] + audit["duplicates"] + audit["invalid"]
    assert audit["latency_samples"] + audit["clock_skew"] == audit["accepted"]
    assert kafka["committed_offsets"] == kafka["end_offsets"]
    assert kafka["committed_offsets"] >= cache["consumed"]

    # Redis stream IDs carry the ingestion millisecond. Compare against the
    # recorded Redis TIME latency before XADD, allowing millisecond rounding.
    errors = []
    for stream_id, fields in redis.xrevrange(STREAM, count=100):
        if fields.get("latency_valid") != "1":
            continue
        generated = datetime.fromisoformat(json.loads(fields["event"])["timestamp"]).timestamp() * 1000
        expected = int(stream_id.split("-")[0]) - generated
        errors.append(abs(expected - float(fields["latency_ms"])))
    assert errors, "Aucune nouvelle mesure exploitable"
    assert max(errors) <= 2, errors

    for _ in range(5):
        second = int(redis.time()[0])
        rate = redis_snapshot()["messages_per_second"]
        count = sum(int(value or 0) for value in redis.mget(
            [f"factory:rate:{i}" for i in range(second-60, second)]))
        if int(redis.time()[0]) == second:
            assert math.isclose(rate, count/60, abs_tol=1e-9)
            break
    else:
        raise AssertionError("Impossible de lire une fenêtre de débit stable")

    if audit["latency_samples"]:
        expected_average = float(redis.get("factory:audit:latency_sum")) / audit["latency_samples"]
        assert math.isclose(cache["latency_ms"], expected_average, abs_tol=1e-6)

    print(json.dumps({"kafka": kafka, "redis_accepted": cache["consumed"],
                      "simulator_acks": cache["produced"], "stream_length": cache["stream_length"],
                      "mongo": mongo, "redis_pending": cache["pending"], "redis_lag": cache["lag"],
                      "dead_letter_retained": cache["dead_letter"], "audit": audit,
                      "kafka_redis_difference": kafka["committed_offsets"] - cache["consumed"],
                      "latency_samples_checked": len(errors), "max_latency_error_ms": round(max(errors), 3),
                      "rate_window_events": count, "rate_messages_per_second": rate,
                      "mean_audit_latency_ms": cache["latency_ms"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    run()
