"""Two-phase test for a controlled MongoDB interruption."""
import argparse
import json
from pathlib import Path
from common.config import db, redis
from producer.main import measure
from tests.test_pipeline import send, wait_for

path=Path("/tmp/smartfactory-recovery.json")
if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("phase", choices=["prepare","send","verify"])
    args=parser.parse_args()
    if args.phase=="prepare":
        machine=db.machines.find_one({"active":True})
        event=measure(machine,"overheat",source="recovery_test")
        path.write_text(event.model_dump_json())
        print("Événement préparé",event.event_id)
    else:
        from common.models import Measurement
        event=Measurement.model_validate_json(path.read_text())
        if args.phase=="send":
            send([event])
            print("Événement livré à Kafka pendant l'interruption",event.event_id)
        else:
            event_id=str(event.event_id)
            agg=wait_for(lambda:db.aggregated_measurements.find_one({"event_ids":event_id}))
            alert=wait_for(lambda:db.alerts.find_one({"event_ids":event_id}) or db.alert_occurrences_archive.find_one({"event_id":event_id}))
            assert agg["event_ids"].count(event_id)==1
            print("PASS reprise MongoDB et alerte",event_id,alert["_id"])
