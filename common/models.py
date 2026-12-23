from datetime import datetime, timezone
from typing import Literal
from uuid import UUID
from pydantic import BaseModel, Field, field_validator, ConfigDict

class Measurement(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    event_id: UUID
    machine_id: str = Field(min_length=1, max_length=80)
    machine_name: str | None = Field(default=None, max_length=120)
    temperature: float = Field(ge=-30, le=300)
    speed: float = Field(ge=0, le=100000)
    parts_per_minute: float = Field(ge=0, le=100000)
    vibration: float = Field(ge=0, le=100)
    energy: float = Field(ge=0, le=100000)
    produced: int = Field(ge=0, le=1000000)
    status: Literal["running", "stopped"]
    timestamp: datetime
    scenario: Literal["normal", "overheat", "vibration", "slowdown", "stop", "recovery"]
    source: Literal["simulator", "manual_demo", "benchmark", "integration_test", "recovery_test", "legacy_unspecified"] = "legacy_unspecified"
    simulated: Literal[True] = True

    @field_validator("timestamp")
    @classmethod
    def check_utc(cls, value):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Horodatage avec fuseau horaire obligatoire")
        return value.astimezone(timezone.utc)

class Thresholds(BaseModel):
    temperature: float = Field(default=85, ge=20, le=250)
    vibration: float = Field(default=6, gt=0, le=100)
    minimum_production: float = Field(default=12, ge=0, le=100000)

class SimulationCommand(BaseModel):
    scenario: Literal["overheat", "vibration", "stop", "recovery", "normal", "slowdown"]
    duration_seconds: int = Field(default=30, ge=10, le=120)

class Machine(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    type: Literal["Moteur", "Pompe", "Convoyeur", "Compresseur", "Production"]
    zone: str = Field(min_length=1, max_length=100)
    worker_id: str | None = None
    part_id: str | None = None
    active: bool = True
    nominal_speed: float = Field(default=1200, gt=0, le=100000)
    nominal_production: float = Field(default=36, gt=0, le=100000)
    thresholds: Thresholds = Field(default_factory=Thresholds)

class Worker(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    role: str = Field(min_length=1, max_length=100)
    shift: Literal["Matin", "Après-midi", "Nuit"]
    email: str = Field(default="", max_length=150)
    active: bool = True

class Part(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    reference: str = Field(min_length=1, max_length=80)
    stock: int = Field(default=0, ge=0)
    description: str = Field(default="", max_length=500)

def detect(event, thresholds):
    alerts = []
    if event.temperature >= thresholds.temperature:
        alerts.append(("overheat", "critical", "Surchauffe"))
    if event.vibration >= thresholds.vibration:
        alerts.append(("vibration", "critical", "Vibration anormale"))
    if event.status == "stopped":
        alerts.append(("stop", "warning", "Machine arrêtée"))
    elif event.parts_per_minute < thresholds.minimum_production:
        alerts.append(("slowdown", "warning", "Baisse de production"))
    return [{"type": kind, "severity": severity, "message": message} for kind, severity, message in alerts]
