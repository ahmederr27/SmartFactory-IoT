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

Le JSON contient event_id, machine_id, timestamp UTC, temperature (°C), speed (tr/min), parts_per_minute, vibration (mm/s), energy (kW), produced (pièces effectivement simulées pendant le cycle), status, scenario et simulated=true. Les erreurs de validation sont retenues dans un flux de diagnostic Redis. Le producteur Kafka utilise l'idempotence et acks=all.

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
| factory:rate:{seconde} | String avec TTL | Débit récent |
| factory:heartbeat:{service} | String avec TTL | Dernière activité du processus |
| factory:ml:evaluation | String JSON | Résultats du jeu de test Isolation Forest si actif |

Une opération Lua relie la déduplication, l'ajout au stream et la valeur instantanée. La rétention cible est d'une heure et la capacité de 200 000 entrées. L'agrégateur calcule une limite de suppression à partir des messages confirmés et en attente. La suppression peut intervenir plus tôt si la capacité approche. À saturation, le consommateur attend et Kafka conserve les données. Redis utilise AOF avec fsync systématique et une politique noeviction.

Le compteur de production du simulateur enregistre les livraisons confirmées par Kafka quand Redis est accessible. Le compteur de consommation compte les événements uniques acceptés de tous les producteurs, y compris les tests et les injections de charge. Les deux compteurs peuvent donc différer. La latence moyenne du dashboard est calculée depuis la première mesure Redis conservée par les compteurs cumulés.

## MongoDB

Base smartfactory. Les identifiants sont des chaînes stables.

| Collection | Champs principaux | Relations et index |
|---|---|---|
| workers | _id, name, role, shift, email, active, simulated | _id unique |
| machines | _id, name, type, zone, worker_id, part_id, active, nominal_speed, nominal_production, thresholds | worker_id → workers, part_id → parts, index sur les deux |
| parts | _id, name, reference, stock, description | reference unique |
| aggregated_measurements | _id, machine_id, window_start, window_seconds, temperature_sum/min/max, vibration_sum/max, speed_sum, energy_sum, produced, measurement_count, anomaly_count, event_ids | index unique machine_id + window_start + window_seconds, index window_start |
| alerts | _id, event_id, machine_id, type, severity, message, timestamp, status, resolved_at, temperature, vibration, scenario | index machine_id + timestamp, status + timestamp, timestamp |
| metadata | _id, machine_count, updated_at | marqueur d'initialisation idempotente |

Les moyennes sont calculées par somme divisée par le nombre de mesures. Un agrégat est visible pendant sa fenêtre et complété à chaque événement, y compris à la reprise. Le compteur anomaly_count compte les mesures comportant au moins une anomalie même si plusieurs seuils sont franchis. L'identifiant d'une alerte combine UUID et type. Les incidents historiques restent consultables après suppression d'une machine.

Lorsque Isolation Forest est actif, l'ingestion ajoute le score et le booléen d'anomalie dans Redis (champ `ml`). Les agrégats ajoutent les compteurs `ml_measurement_count`, `ml_anomaly_count`, `threshold_anomalies_scored` et la somme `ml_score_sum`. Les agrégats créés avant l'activation restent compatibles ; le modèle ne modifie pas les seuils métier.

### Exemple de relation

M-0001 → W-001 et P-001. Un événement de M-0001 alimente l'agrégat de cette machine pour la minute UTC correspondante et éventuellement des alertes.

## Reprise et limites

Les offsets Kafka sont confirmés après Redis. Les entrées en attente du groupe sont relues par le même agrégateur après un redémarrage. Chaque agrégat conserve les UUID déjà intégrés, et chaque alerte possède une clé déterministe. Ces mécanismes rendent les reprises normales idempotentes. Le prototype fonctionne avec un agrégateur unique et un seul broker Kafka, sans haute disponibilité. La mémoire Redis, la taille BSON maximale de 16 Mio d'un document et le stockage Kafka/MongoDB limitent les configurations intensives. Le volume d'alertes augmente avec la fréquence des mesures anormales. Pour un contexte réel, une politique de corrélation et de conservation des incidents ainsi qu'une authentification seraient nécessaires. Tous les ports publiés sont limités à localhost.

## Sources techniques

- [Docker Apache Kafka](https://kafka.apache.org/39/getting-started/docker/)
- [Configuration Kafka 3.9](https://kafka.apache.org/39/generated/kafka_config.html)
- [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)
- [XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)
- [XACK](https://redis.io/docs/latest/commands/xack/)
- [Index uniques MongoDB](https://www.mongodb.com/docs/manual/core/index-unique/)
