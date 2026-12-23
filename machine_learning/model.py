"""Isolation Forest experiment on synthetic measurements."""
import json
import os
import random
from pathlib import Path

import joblib
from sklearn.ensemble import IsolationForest
from sklearn.metrics import confusion_matrix, precision_score, recall_score, f1_score

from common.models import Machine, Thresholds, detect
from producer.main import measure

MODEL_PATH = Path(os.getenv("ML_MODEL_PATH", "/models/isolation_forest.joblib"))
FEATURES = ["temperature", "vibration", "relative_speed", "relative_production", "energy"]

def features(event, machine):
    return [event.temperature, event.vibration,
            event.speed / machine["nominal_speed"],
            event.parts_per_minute / machine["nominal_production"],
            event.energy]

def examples():
    return [
        Machine(name=f"ML-{index}", type="Moteur", zone="Simulation",
                nominal_speed=900+index*150, nominal_production=30+index*6).model_dump()
        | {"_id": f"ML-{index}"}
        for index in range(5)
    ]

def metrics(labels, predictions):
    tn, fp, fn, tp = map(int, confusion_matrix(labels, predictions, labels=[0, 1]).ravel())
    return {"tn": tn, "fp": fp, "fn": fn, "tp": tp,
            "precision": round(float(precision_score(labels, predictions, zero_division=0)), 4),
            "recall": round(float(recall_score(labels, predictions, zero_division=0)), 4),
            "f1": round(float(f1_score(labels, predictions, zero_division=0)), 4)}

def train(path=MODEL_PATH):
    machines = examples()
    random.seed(42)
    training = [features(measure(machine, "normal"), machine)
                for machine in machines for _ in range(300)]
    model = IsolationForest(n_estimators=80, contamination=.03, random_state=42, n_jobs=1)
    model.fit(training)

    # Distinct seed, held-out data, and known scenario labels.
    random.seed(1729)
    vectors, labels, cutoff_predictions, scenario_names = [], [], [], []
    for scenario in ["normal", "overheat", "vibration", "slowdown", "stop", "recovery"]:
        for index in range(100):
            machine = machines[index % len(machines)]
            event = measure(machine, scenario)
            vectors.append(features(event, machine))
            labels.append(int(scenario not in ("normal", "recovery")))
            cutoff_predictions.append(int(bool(detect(event, Thresholds.model_validate(machine["thresholds"])))))
            scenario_names.append(scenario)
    predicted = [int(value == -1) for value in model.predict(vectors)]
    report = {"simulated": True, "training_samples": len(training), "test_samples": len(labels),
              "features": FEATURES, "contamination": .03, "model": metrics(labels, predicted),
              "thresholds": metrics(labels, cutoff_predictions),
              "scenario_detections": {
                  name: sum(value for value, scenario in zip(predicted, scenario_names) if scenario == name)
                  for name in set(scenario_names)
              }}
    bundle = {"model": model, "report": report}
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    joblib.dump(bundle, temporary, compress=3)
    os.replace(temporary, path)
    return bundle

def load_or_train():
    if MODEL_PATH.exists():
        return joblib.load(MODEL_PATH)
    return train()

def score(model, event, machine):
    # Positive score means outlier; zero is the experimental model cutoff.
    decision = -float(model.decision_function([features(event, machine)])[0])
    return {"score": round(decision, 6), "anomaly": decision > 0}
