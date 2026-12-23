import argparse
import logging
import os
import random
import time
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException
from common.config import KAFKA, TOPIC, INTERVAL, db, redis, utcnow, heartbeat
from common.models import Measurement
from database.seed import seed

log = logging.getLogger("producer")
SCENARIOS = ["normal", "overheat", "vibration", "slowdown", "stop", "recovery"]

def ensure_topic():
    admin = AdminClient({"bootstrap.servers": KAFKA})
    try:
        admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])[TOPIC].result(20)
    except KafkaException as exc:
        if exc.args[0].name() != "TOPIC_ALREADY_EXISTS":
            raise

def measure(machine, scenario, interval=INTERVAL):
    rate = min(100000, max(0, random.gauss(machine["nominal_production"], 2)))
    speed = min(100000, max(0, random.gauss(machine["nominal_speed"], 35)))
    temperature = random.gauss(55, 3)
    vibration = max(0, random.gauss(2.1, .3))
    energy = random.gauss(8, .5)
    status = "running"
    if scenario == "overheat":
        temperature = machine["thresholds"]["temperature"] + random.uniform(5, 15)
    elif scenario == "vibration":
        vibration = min(100, machine["thresholds"]["vibration"] + random.uniform(1, 3))
    elif scenario == "slowdown":
        rate *= .12
        speed *= .3
    elif scenario == "stop":
        rate, speed, vibration, energy, status = 0, 0, 0, .3, "stopped"
    quantity = rate * interval / 60
    produced = min(1000000, int(quantity) + int(random.random() < quantity % 1))
    return Measurement(event_id=uuid4(), machine_id=machine["_id"], timestamp=utcnow(),
                       temperature=round(temperature, 2), speed=round(speed, 2),
                       parts_per_minute=round(rate, 2), vibration=round(vibration, 2),
                       energy=round(max(0, energy), 2), produced=produced, status=status, scenario=scenario)

def auto_scenario(cycle, index):
    phase = (cycle + index * 7) % 90
    if phase < 50:
        return "normal"
    return SCENARIOS[1 + (phase-50)//8]

def run(scenario, cycles, interval, machine_id=None):
    ensure_topic()
    seed()
    producer = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "acks": "all",
                         "linger.ms": 5, "delivery.timeout.ms": 120000})
    failures = []
    def delivered(error, message):
        if error:
            failures.append(str(error))
            log.error("Échec de livraison : %s", error)
        else:
            try:
                redis.incr("factory:metrics:produced")
            except Exception:
                log.warning("Compteur Redis indisponible")

    cycle = 0
    while cycles is None or cycle < cycles:
        start = time.monotonic()
        query = {"active": True}
        if machine_id:
            query["_id"] = machine_id
        machines = list(db.machines.find(query).sort("_id", 1))
        for index, machine in enumerate(machines):
            event = measure(machine, auto_scenario(cycle, index) if scenario == "auto" else scenario, interval)
            while True:
                try:
                    producer.produce(TOPIC, key=event.machine_id, value=event.model_dump_json(), on_delivery=delivered)
                    break
                except BufferError:
                    producer.poll(.2)
            producer.poll(0)
        pending = producer.flush(130)
        if pending or failures:
            raise RuntimeError(f"Livraison Kafka incomplète : {pending} en attente, {failures[:3]}")
        try:
            heartbeat("producer")
        except Exception:
            log.warning("Heartbeat Redis indisponible")
        log.info("Cycle %s : %s événements livrés (%s)", cycle, len(machines), scenario)
        cycle += 1
        if cycles is None or cycle < cycles:
            time.sleep(max(0, interval-(time.monotonic()-start)))

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=["auto"]+SCENARIOS, default=os.getenv("SCENARIO", "auto"))
    parser.add_argument("--cycles", type=int)
    parser.add_argument("--interval", type=float, default=INTERVAL)
    parser.add_argument("--machine")
    args = parser.parse_args()
    if args.interval <= 0 or (args.cycles is not None and args.cycles <= 0):
        parser.error("Intervalle et cycles positifs requis")
    run(args.scenario, args.cycles, args.interval, args.machine)

