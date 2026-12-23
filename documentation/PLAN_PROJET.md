# Plan de réalisation

Bachelor Big Data, EST Fkih Ben Salah, 2026–2027. Module Bases de données SQL et NoSQL, mini-projet 13.

## Étapes

- [x] Inspection de l’environnement et architecture initiale
- [ ] Infrastructure Docker et vérification des connexions
- [ ] Simulation des capteurs
- [ ] Pipeline Kafka → Redis
- [ ] Agrégation Redis → MongoDB
- [ ] API FastAPI
- [ ] Dashboard React
- [ ] Alertes et scénarios industriels
- [ ] Évaluation de la faisabilité du ML facultatif
- [ ] Tests de bout en bout, reprise et charge
- [ ] Documentation et livraison GitHub

## Architecture

```mermaid
flowchart LR
  S[Capteurs Python] --> K[Kafka]
  K --> C[Consumer Python]
  C --> R[Redis Streams]
  R --> A[Agrégateur Python]
  A --> M[MongoDB]
  R --> API[FastAPI]
  M --> API
  API --> UI[React]
  M --> S
  M --> C
```

Kafka conserve les événements bruts. Redis contient les flux récents, les dernières valeurs et les indicateurs temps réel. MongoDB contient le catalogue, les agrégats et les incidents durables. Chaque événement porte un UUID et un horodatage UTC. Les consommateurs accusent réception après persistance et les agrégats sont idempotents.

## Journal de validation

Le dossier initial contient uniquement `.git`. Branche `main` sans commit. Docker Desktop utilise le moteur Linux. Le dépôt distant `ahmederr27/SmartFactory-IoT` a été confirmé privé et vide par GitHub CLI. Node.js 24.15.0, npm 11.12.1, Git 2.56.1, Compose 5.8.1 détectés. Les opérations Docker et GitHub nécessitent l’accès autorisé hors sandbox.
