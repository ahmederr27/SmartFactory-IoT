import os
from common.config import db, utcnow
from common.models import Machine, Worker, Part

TYPES = ["Moteur", "Pompe", "Convoyeur", "Compresseur", "Production"]

def indexes():
    db.machines.create_index("worker_id")
    db.machines.create_index("part_id")
    db.parts.create_index("reference", unique=True)
    db.aggregated_measurements.create_index([("machine_id", 1), ("window_start", 1), ("window_seconds", 1)], unique=True)
    db.aggregated_measurements.create_index("window_start")
    db.alerts.create_index([("machine_id", 1), ("timestamp", -1)])
    db.alerts.create_index([("status", 1), ("timestamp", -1)])
    db.alerts.create_index("timestamp")

def seed():
    indexes()
    count = int(os.getenv("MACHINE_COUNT", "12"))
    if not 1 <= count <= 5000:
        raise ValueError("MACHINE_COUNT doit être entre 1 et 5000")
    previous = db.metadata.find_one({"_id": "seed"}) or {}
    initial_count = previous.get("machine_count", 0)
    if initial_count == 0:
        for i in range(6):
            worker = Worker(name=f"Opérateur simulé {i+1}", role="Technicien de production", shift=["Matin", "Après-midi", "Nuit"][i%3])
            db.workers.update_one({"_id": f"W-{i+1:03}"}, {"$setOnInsert": worker.model_dump() | {"simulated": True}}, upsert=True)
        for i, name in enumerate(["Rotor", "Joint", "Support", "Carter", "Axe"]):
            part = Part(name=name, reference=f"REF-{i+1:03}", stock=250+i*100, description="Pièce de démonstration")
            db.parts.update_one({"_id": f"P-{i+1:03}"}, {"$setOnInsert": part.model_dump() | {"simulated": True}}, upsert=True)
    for i in range(initial_count, count):
        kind = TYPES[i%len(TYPES)]
        machine = Machine(name=f"{kind} {i+1:02}", type=kind, zone=f"Atelier {chr(65+i%3)}",
                          worker_id=f"W-{i%6+1:03}", part_id=f"P-{i%5+1:03}",
                          nominal_speed=900+(i%5)*150, nominal_production=30+(i%5)*6)
        db.machines.update_one({"_id": f"M-{i+1:04}"}, {"$setOnInsert": machine.model_dump() | {"simulated": True}}, upsert=True)
    db.metadata.update_one({"_id": "seed"}, {"$max": {"machine_count": count}, "$set": {"updated_at": utcnow()}}, upsert=True)

if __name__ == "__main__":
    seed()
    print("Catalogue de démonstration et index initialisés.")

