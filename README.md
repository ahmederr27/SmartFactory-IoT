# SmartFactory IoT

Industrial telemetry monitoring and real-time analytics using Kafka, Redis Streams and MongoDB. This educational prototype simulates connected machines and provides an eight-page French-language dashboard for monitoring equipment, production and incidents.

Developed as a Big Data bachelor's coursework project at EST Fkih Ben Salah for the SQL and NoSQL Databases module.

![Industrial monitoring dashboard showing simulated factory data](assets/dashboard.png)

## Features

- Simulated telemetry from configurable machines, including temperature, vibration, speed and production.
- Kafka event ingestion, idempotent processing, invalid-message diagnostics and Redis Streams.
- Windowed aggregation in MongoDB, real-time measurements and historical analytics.
- Incident correlation, configurable thresholds and experimental Isolation Forest anomaly detection.
- Equipment, worker and part catalog management, scenario controls and pipeline observability.

## Architecture

```mermaid
flowchart LR
    P[Python simulator] --> K[Apache Kafka]
    K --> C[Python consumer]
    C --> R[Redis Streams]
    R --> A[Windowed aggregation]
    A --> M[(MongoDB)]
    R --> API[FastAPI]
    M --> API
    API --> UI[React dashboard]
```

| Layer | Technologies |
| --- | --- |
| Ingestion and processing | Python, Apache Kafka, Redis Streams |
| Historical storage | MongoDB |
| API | FastAPI, Pydantic, Swagger UI |
| Frontend | React, TypeScript, Vite, Nginx |
| Machine learning | scikit-learn, Isolation Forest |
| Infrastructure | Docker Compose |

## Getting started

Requirements: Docker Desktop running Linux containers, Docker Compose, and PowerShell on Windows. The repository provides pinned Python dependencies in `requirements.txt` and locked frontend dependencies in `frontend/package-lock.json`.

From the repository root:

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose up -d --build --wait
docker compose ps
```

| Service | Local address |
| --- | --- |
| Dashboard | http://localhost:5173 |
| Swagger API documentation | http://localhost:8000/docs |
| Health endpoint | http://localhost:8000/api/health |
| Kafka | localhost:9092 |
| Redis | localhost:16379 |
| MongoDB | localhost:27017 |

The first build downloads dependencies. Wait for several simulation cycles. Data is generated automatically. The default configuration uses 12 machines, a two-second sampling interval and 60-second UTC aggregation windows. Configuration is available in `.env.example`.

Redis uses host port 16379 to avoid conflicts with port 6379. All infrastructure ports are bound to localhost. Named Docker volumes preserve Kafka, Redis and MongoDB data between restarts.

The environment variables `MACHINE_COUNT`, `SENSOR_INTERVAL_SECONDS`, `WINDOW_SECONDS`, `SCENARIO`, `REDIS_RETENTION_SECONDS` and `REDIS_MAX_STREAM_LENGTH` control the simulation and data retention. Increase `MACHINE_COUNT` to add catalog machines. Use the equipment management interface to deactivate machines when reducing the active fleet. Run `docker compose up -d` after changing the configuration.

To pause and resume the environment:

```powershell
docker compose stop
docker compose start
```

To remove project containers while retaining their data volumes, run `docker compose down`.

## Demonstration and validation

From the dashboard, open **Temps réel**, select a machine, and dispatch an overheat scenario. Open **Alertes** to follow the incident, then dispatch recovery and check the period in **Historique**. The **Pipeline** view shows the Kafka, Redis and MongoDB counters.

For a quick startup check, run the following from PowerShell after Compose reports the services as healthy.

```powershell
Invoke-RestMethod http://localhost:8000/api/health
```

The health response reports Kafka, Redis and MongoDB connectivity. The full Compose integration test below exercises state changes. Use an isolated demonstration instance when validating changes.

Use the real-time dashboard's simulation controls, or trigger a scenario from the CLI:

```powershell
docker compose exec producer python -m producer.main --scenario overheat --cycles 3 --machine M-0001
docker compose exec producer python -m producer.main --scenario recovery --cycles 3 --machine M-0001
docker compose exec backend python -m tests.test_pipeline
docker compose exec backend python -m scripts.benchmark --counts 50 200 500
```

Available scenarios include `normal`, `overheat`, `vibration`, `slowdown`, `stop`, `recovery` and `auto`. From the dashboard, select a machine, scenario and duration in **Temps réel → Pilotage de la simulation**. The background producer reads the temporary command and publishes telemetry to Kafka. Incident history remains available after recovery.

### Isolation Forest

The model is trained when the consumer first starts, stored in the `ml_data` volume and loaded on restart. Set `ML_ENABLED=false` in `.env` to disable experimental inference while retaining threshold-based alerting. To reproduce training and reload the model:

```powershell
docker compose exec consumer python -m machine_learning.train
docker compose restart consumer
```

The dashboard displays inference scores, compares threshold and ML detections, and reports the synthetic evaluation's confusion matrix.

The browser test requires Node.js and Microsoft Edge:

```powershell
cd frontend
npm.cmd ci
node tests/browser.mjs
cd ..
```

## Recorded results

The project's December 23, 2026 audit recorded these results in a single-machine simulation environment.

| Metric | Recorded result |
| --- | ---: |
| Accepted Redis events and aggregated MongoDB measurements | 29,431 each |
| Redis–MongoDB count difference | 0 |
| Normal simulation throughput | 6.00 events/s |
| Isolation Forest precision | 97.91% |
| Isolation Forest recall | 70.25% |
| Isolation Forest F1 | 0.818 |

The integration test covered duplicate handling, malformed input, alert correlation, recovery and persistence. The browser test covered the eight pages, scenario controls and responsive layout. See the existing reports for the full benchmark methodology and synthetic-model evaluation.

![Kafka, Redis and MongoDB pipeline monitoring](assets/pipeline.png)

## Further documentation

- [Project plan](documentation/PLAN_PROJET.md)
- [Architecture and modeling](documentation/ARCHITECTURE.md)
- [Recorded tests](documentation/RESULTATS_TESTS.md)
- [Final audit](documentation/AUDIT_FINAL.md)
- [Screenshot guide](documentation/GUIDE_CAPTURES.md)
- [ML protocol](machine_learning/README.md)

All telemetry and equipment records are simulated. The anomaly-detection experiment has been evaluated on synthetic data and requires further evaluation before use on real equipment.

For the documentation review, Compose configuration and the six deterministic simulation scenarios were checked. The integration and browser results in the linked reports are from the original project runs.
