# SmartFactory-IoT

**Système de surveillance industrielle pour l'usine connectée** — Mini-projet nº 13, module Bases de données SQL et NoSQL. Bachelor Big Data, EST Fkih Ben Salah, année universitaire 2026–2027.

SmartFactory-IoT simule un parc industriel et permet de suivre les mesures, les incidents et les performances depuis une interface web en français.

## Démarrage sous Windows

Prérequis : Docker Desktop démarré en mode conteneurs Linux, Docker Compose et un terminal PowerShell ouvert à la racine du projet.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose up -d --build --wait
docker compose ps
```

Une première construction télécharge les images et les dépendances. Les données de démonstration sont initialisées automatiquement. Attendre quelques cycles pour voir les premiers graphiques.

| Service | Accès local |
|---|---|
| Dashboard React | http://localhost:5173 |
| API Swagger | http://localhost:8000/docs |
| Santé des services | http://localhost:8000/api/health |
| Kafka | localhost:9092 |
| Redis | localhost:16379 |
| MongoDB | localhost:27017 |

Le port Redis hôte 16379 a été choisi car 6379 est déjà occupé sur l'ordinateur de développement. Dans les conteneurs, Redis reste sur redis:6379.

## Arrêt et reprise

```powershell
docker compose stop
docker compose start
```

Pour retirer les conteneurs du projet et libérer les ports tout en conservant les volumes :

```powershell
docker compose down
```

Les volumes nommés Kafka, Redis et MongoDB conservent les données après un redémarrage. Ne pas ajouter `-v` si l'historique doit être conservé.

## Architecture

```mermaid
flowchart LR
  P[Simulateur Python] --> K[Kafka]
  K --> C[Consumer Python]
  C --> R[Redis Streams]
  R --> A[Agrégateur Python]
  A --> M[MongoDB]
  R --> API[FastAPI]
  M --> API
  API --> U[React / TypeScript]
```

**Toutes les données sont simulées.** Les machines, les ouvriers et les pièces forment un catalogue MongoDB. Redis conserve les dernières valeurs et les événements récents. Kafka découple les producteurs des consommateurs. L'agrégation utilise des fenêtres UTC de 60 secondes par défaut.

## Paramétrage et scénarios

Modifier `.env` puis relancer `docker compose up -d`. Les valeurs `MACHINE_COUNT` (12 par défaut), `SENSOR_INTERVAL_SECONDS` (2), `WINDOW_SECONDS` (60), `SCENARIO` (auto), `REDIS_RETENTION_SECONDS` (3600) et `REDIS_MAX_STREAM_LENGTH` (200000) sont configurables. Augmenter MACHINE_COUNT ajoute des machines de démonstration au catalogue. Désactiver ou supprimer les machines existantes via la gestion du parc pour diminuer leur nombre actif.

Déclencher une anomalie spécifique pendant trois cycles :

```powershell
docker compose exec producer python -m producer.main --scenario overheat --cycles 3 --machine M-0001
docker compose exec producer python -m producer.main --scenario recovery --cycles 3 --machine M-0001
```

Scénarios disponibles : `normal`, `overheat`, `vibration`, `slowdown`, `stop`, `recovery`, `auto` (cycle varié). Le producteur de fond continue en parallèle. Le journal d'alertes conserve les incidents, même après récupération.

Pour une démonstration interactive, ouvrir **Temps réel → Pilotage de la simulation**, choisir une machine, un scénario et une durée, puis cliquer sur Déclencher. Le producteur de fond lit la commande temporaire et publie les mesures sur Kafka. Le retour à la normale peut être déclenché avec le même panneau ; à l'expiration, le scénario par défaut reprend.

## Fonctionnalités

- Dashboard général, surveillance des mesures en temps réel, graphiques et état des machines.
- CRUD des machines, ouvriers et pièces, affectations et seuils d'alerte.
- Historique des agrégats, statistiques et comparaison des performances.
- Alertes par seuil regroupées en incidents (occurrences, première et dernière détection, résolution manuelle ou retour à la normale).
- Supervision des services, débit moyen récent, latence, backlog et heartbeats.
- Isolation Forest expérimental, score par mesure et comparaison aux seuils sur un jeu simulé.

## Expérimentation Isolation Forest

Le modèle est entraîné au premier démarrage du consommateur dans le volume `ml_data` et chargé lors des redémarrages. Il peut être désactivé en mettant `ML_ENABLED=false` dans `.env`, puis en relançant Compose. Les alertes par seuil continuent de fonctionner.

```powershell
docker compose exec consumer python -m machine_learning.train
docker compose restart consumer
```

Cette commande entraîne et sauvegarde le modèle, affiche les résultats d'évaluation et le redémarrage recharge le modèle. Le dashboard temps réel affiche le score, l'historique compare le nombre de détections sur les mêmes mesures, et la supervision présente la matrice de confusion synthétique.

Voir le [protocole ML](machine_learning/README.md).

## Validation

```powershell
docker compose exec backend python -m tests.test_pipeline
docker compose exec backend python -m scripts.benchmark --counts 50 200 500
```

Pour le test navigateur automatisé sur Windows avec Microsoft Edge :

```powershell
cd frontend
npm ci
node tests/browser.mjs
cd ..
```

Le test navigateur prend de véritables captures dans `captures/`. Il vérifie les huit pages à 100 % sur plusieurs largeurs, le pilotage des scénarios à travers le pipeline, l'actualisation des mesures et le CRUD ouvrier.

## Documentation académique

- [Plan de projet](documentation/PLAN_PROJET.md)
- [Architecture et modélisation](documentation/ARCHITECTURE.md)
- [Résultats des tests](documentation/RESULTATS_TESTS.md)
- [Guide des captures](documentation/GUIDE_CAPTURES.md)
- [Audit final et mesures de contrôle](documentation/AUDIT_FINAL.md)

Ce prototype est prévu pour une démonstration locale. Les ports Docker sont exposés uniquement sur localhost et les données ne représentent aucun équipement réel.
