# Plan de réalisation

Bachelor Big Data, EST Fkih Ben Salah, 2026–2027. Module Bases de données SQL et NoSQL, mini-projet 13.

## Étapes

- [x] Inspection de l’environnement et architecture initiale
- [x] Infrastructure Docker et vérification des connexions
- [x] Simulation des capteurs
- [x] Pipeline Kafka → Redis
- [x] Agrégation Redis → MongoDB
- [x] API FastAPI
- [x] Dashboard React
- [x] Alertes et scénarios industriels
- [x] Expérimentation Isolation Forest facultative
- [x] Tests de bout en bout, reprise et charge
- [x] Documentation et finalisation du dépôt local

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

| Étape | Fichiers et validation | Commit |
|---|---|---|
| Initialisation | README, AGENTS, plan, ignore ; dépôt et environnement inspectés | f2b5ff1 |
| Infrastructure | Compose, Dockerfile, dépendances, env ; Kafka, Redis, MongoDB healthy et ping | 82e8678 |
| Simulateur | common/, producer/, database/ ; 12 événements par cycle et six scénarios validés | dd32986 |
| Ingestion | consumer/ ; stream, latest, UUID dupliqué et message invalide vérifiés | 2ad2ebd |
| Agrégation | aggregation/ ; fenêtre unique, alertes et reprise persistante | 50b5e10 |
| API | backend/ ; CRUD, références, conflits, filtres et résolution testés | 257674f |
| Dashboard | frontend/ ; compilation, 8 pages, actualisation et CRUD via Edge, responsive 390 px | c6ec555 |
| ML facultatif | machine_learning/, consumer/, aggregation/, backend/, frontend/ ; modèle sauvegardé, test synthétique, mesure du score et de l'impact débit | 81a9b82 |
| Charge et reprise | tests/, scripts/ ; 50, 200, 500 événements, interruption et redémarrage | 1c20039 |
| Correctifs de reprise | Nginx résout le backend après recréation et son contrôle de santé vérifie également le proxy | 1e599e1 |
| Test ML final | Score/prediction cohérents et arrêt simulé détecté par Isolation Forest, pipeline et CRUD réussis | 457647f |
| Documentation | README, architecture, résultats de tests, guide de captures | Documentation finale |

Les chiffres réels et la méthode de mesure sont disponibles dans [RESULTATS_TESTS.md](RESULTATS_TESTS.md).
