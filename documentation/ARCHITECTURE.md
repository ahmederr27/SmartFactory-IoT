# Architecture et modélisation

## Contexte

Les équipements industriels émettent des mesures fréquentes. Le projet simule ces capteurs pour étudier la circulation de données et la complémentarité entre une plateforme de streaming et deux bases NoSQL. Il est destiné au module Bases de données SQL et NoSQL de l'EST de Fkih Ben Salah, année 2026–2027.

## Chaîne de traitement

1. Le producteur charge les machines actives ainsi que leurs paramètres MongoDB, simule les mesures et publie un événement par machine à chaque cycle.
2. Kafka reçoit les événements sur trois partitions. La clé de partition est l'identifiant machine. Le broker fonctionne en KRaft, avec le listener interne kafka:29092 et le listener hôte localhost:9092.
3. Un consommateur Python valide le contrat Pydantic, lit la configuration, détecte les dépassements de seuils et inscrit les événements dans Redis. Il confirme l'offset Kafka après succès.
4. L'agrégateur rejoint le groupe Redis Streams mongo-aggregation. Il met à jour une fenêtre MongoDB par événement et accuse réception après les écritures des agrégats et alertes.
5. FastAPI combine le catalogue, les dernières valeurs et l'historique. React interroge l'API toutes les 2 à 10 secondes selon la page.

Le proxy Nginx résout le nom de service backend via le DNS interne de Docker avec un cache de cinq secondes. Cette configuration a été vérifiée après recréation du conteneur FastAPI. Le contrôle de santé du frontend passe par l'API pour vérifier aussi la liaison proxy.

## Kafka

| Élément | Valeur |
|---|---|
| Topic | factory.measurements.v1 |
| Partitions | 3 |
| Réplication | 1 (broker pédagogique local) |
| Rétention | 168 heures |
| Groupe | redis-ingestion |
| Identifiant | UUID v4 event_id |
| Clé | machine_id |

Le JSON contient event_id, machine_id, machine_name (facultatif), timestamp UTC, temperature (°C), speed (tr/min), parts_per_minute, vibration (mm/s), energy (kW), produced (pièces effectivement simulées pendant le cycle), status, scenario, source et simulated=true. Les anciens événements sans source sont lus comme `legacy_unspecified`. Les producteurs récents identifient le simulateur, le pilotage manuel, les tests de charge, d'intégration et de reprise. Les erreurs de validation sont retenues dans un flux de diagnostic Redis. Le producteur Kafka utilise l'idempotence et acks=all.

## Redis

| Clé | Type | Fonction |
|---|---|---|
| factory:measurements | Stream | JSON événement, alertes, latence en ms |
| factory:latest:{machine_id} | Hash | Dernière mesure, horodatage et alertes |
| factory:offset:{topic}:{partition} | String | Dernier offset inscrit |
| factory:seen:{event_id} | String avec TTL | Déduplication des UUID à court terme |
| factory:alerts | Pub/Sub | Notification immédiate |
| factory:dead-letter | Stream | Diagnostics d'événements invalides, environ 1 000 entrées |
| factory:metrics:* | String | Compteurs cumulés et somme de latence |
| factory:audit:* | Strings et hash | Compteurs depuis l'audit, sources acceptées et échantillons de latence |
| factory:simulation:{machine_id} | String JSON avec TTL | Commande de simulation temporaire lue par le producteur |
| factory:latency:{sum,count}:{second} | Strings avec TTL | Sommes et échantillons de latence pour la fenêtre récente |
| factory:rate:{seconde} | String avec TTL | Débit récent |
| factory:heartbeat:{service} | String avec TTL | Dernière activité du processus |
| factory:ml:evaluation | String JSON | Résultats du jeu de test Isolation Forest si actif |

Une opération Lua relie la déduplication, l'ajout au stream et la valeur instantanée. La rétention cible est d'une heure et la capacité de 200 000 entrées. L'agrégateur calcule une limite de suppression à partir des messages confirmés et en attente. La suppression peut intervenir plus tôt si la capacité approche. À saturation, le consommateur attend et Kafka conserve les données. Redis utilise AOF avec fsync systématique et une politique noeviction.

Le compteur de production du simulateur enregistre les livraisons confirmées par Kafka quand Redis est accessible. Le compteur de consommation compte les événements uniques acceptés de tous les producteurs, y compris les tests et les injections de charge. Les deux compteurs peuvent donc différer. Le débit affiché est mesuré sur les 60 dernières secondes complètes à partir de Redis TIME. La latence Redis est calculée entre le timestamp de génération et l'heure du serveur Redis juste avant XADD. Les valeurs négatives signalent un écart d'horloge et sont exclues des moyennes. L'API expose aussi les offsets Kafka, leurs retards, le nombre de mesures agrégées MongoDB et des compteurs séparés pour les doublons et les messages invalides depuis l'audit.

## MongoDB

Base smartfactory. Les identifiants sont des chaînes stables.

| Collection | Champs principaux | Relations et index |
|---|---|---|
| workers | _id, name, role, shift, email, active, simulated | _id unique |
| machines | _id, name, type, zone, worker_id, part_id, active, nominal_speed, nominal_production, thresholds | worker_id → workers, part_id → parts, index sur les deux |
| parts | _id, name, reference, stock, description | reference unique |
| aggregated_measurements | _id, machine_id, window_start, window_seconds, temperature_sum/min/max, vibration_sum/max, speed_sum, energy_sum, produced, measurement_count, anomaly_count, event_ids | index unique machine_id + window_start + window_seconds, index window_start |
| alerts | _id, event_ids, machine_id, type, occurrence_count, first_detected_at, last_detected_at, active, status, resolved_at, recovered_at, resolution_reason, severity, message et dernière mesure | index machine_id + timestamp, status + timestamp, timestamp, event_ids et index partiel unique machine_id + type si active |
| alert_occurrences_archive | Documents d'alertes unitaires antérieurs à l'audit, conservés avec leurs identifiants et statuts originaux | _id unique |
| metadata | _id, machine_count, updated_at | marqueur d'initialisation idempotente |

Les moyennes sont calculées par somme divisée par le nombre de mesures. Un agrégat est visible pendant sa fenêtre et complété à chaque événement, y compris à la reprise. Le compteur anomaly_count compte les mesures comportant au moins une anomalie même si plusieurs seuils sont franchis. Un incident actif par machine et type regroupe les mesures successives qui détectent la même condition. Chaque occurrence possède un UUID dédupliqué. Quand la condition disparaît, l'incident est clôturé et résolu automatiquement. Une résolution manuelle reste acquise même si la condition persiste ; une récidive après retour à la normale crée un nouvel incident. L'historique unitaire antérieur est archivé puis regroupé avec un écart maximal de max(10 s, 3 cycles). Les anciens groupes sont inactifs et conservent le statut de leur dernière détection. Les incidents historiques restent consultables après suppression d'une machine.

Lorsque Isolation Forest est actif, l'ingestion ajoute le score et le booléen d'anomalie dans Redis (champ `ml`). Les agrégats ajoutent les compteurs `ml_measurement_count`, `ml_anomaly_count`, `threshold_anomalies_scored` et la somme `ml_score_sum`. Les agrégats créés avant l'activation restent compatibles ; le modèle ne modifie pas les seuils métier.

### Exemple de relation

M-0001 → W-001 et P-001. Un événement de M-0001 alimente l'agrégat de cette machine pour la minute UTC correspondante et éventuellement des alertes.

## Reprise et limites

Les offsets Kafka sont confirmés après Redis. Les entrées en attente du groupe sont relues par le même agrégateur après un redémarrage. Chaque agrégat et chaque incident conserve les UUID déjà intégrés. Ces mécanismes rendent les reprises normales idempotentes. Le prototype fonctionne avec un agrégateur unique et un seul broker Kafka, sans haute disponibilité. La mémoire Redis, la taille BSON maximale de 16 Mio d'un document et le stockage Kafka/MongoDB limitent les configurations intensives, notamment les incidents exceptionnellement longs. Une politique de rétention industrielle et une authentification resteraient nécessaires pour une vraie usine. Tous les ports publiés sont limités à localhost.

## Sources techniques

- [Docker Apache Kafka](https://kafka.apache.org/39/getting-started/docker/)
- [Configuration Kafka 3.9](https://kafka.apache.org/39/generated/kafka_config.html)
- [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)
- [XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)
- [XACK](https://redis.io/docs/latest/commands/xack/)
- [Index uniques MongoDB](https://www.mongodb.com/docs/manual/core/index-unique/)
