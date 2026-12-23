# Guide des captures réelles

Effectuer les captures après le démarrage effectif. Enregistrer les fichiers dans captures/. Utiliser Win+Maj+S et vérifier que les informations affichées sont lisibles. Les résultats doivent provenir de l'exécution locale.

| Fichier | Commande ou action | Légende académique |
|---|---|---|
| 01-conteneurs.png | docker compose ps | Conteneurs SmartFactory-IoT et état des services |
| 02-kafka-topic.png | docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic factory.measurements.v1 | Topic Kafka, partitions et réplication |
| 03-kafka-event.png | docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic factory.measurements.v1 --from-beginning --max-messages 1 | Mesure JSON simulée reçue par Kafka |
| 04-redis-stream.png | docker compose exec redis redis-cli XREVRANGE factory:measurements + - COUNT 1 | Dernier événement du Redis Stream |
| 05-redis-latest.png | docker compose exec redis redis-cli HGETALL factory:latest:M-0001 | Dernières mesures d'une machine |
| 06-redis-groupe.png | docker compose exec redis redis-cli XINFO GROUPS factory:measurements | Groupe d'agrégation et messages non confirmés |
| 07-mongo-catalogue.png | docker compose exec mongo mongosh smartfactory --quiet --eval 'db.machines.findOne()' | Document d'une machine et ses relations |
| 08-mongo-agregat.png | docker compose exec mongo mongosh smartfactory --quiet --eval 'db.aggregated_measurements.findOne({}, {event_ids: 0})' | Agrégat temporel et statistiques |
| 09-mongo-alertes.png | docker compose exec mongo mongosh smartfactory --quiet --eval 'db.alerts.findOne({type:"overheat"})' | Incident de surchauffe enregistré |
| 10-swagger.png | Ouvrir http://localhost:8000/docs | Documentation interactive de FastAPI |
| 11-dashboard.png | Ouvrir http://localhost:5173/#dashboard | Tableau de bord du parc industriel |
| 12-live.png | Ouvrir http://localhost:5173/#live et attendre plusieurs mesures | Surveillance des capteurs et courbes actualisées |
| 13-machines.png | Ouvrir http://localhost:5173/#machines puis modifier une machine | Catalogue des machines et seuils d'alerte |
| 14-ouvriers.png | Ouvrir http://localhost:5173/#workers | Gestion des ouvriers simulés |
| 15-pieces.png | Ouvrir http://localhost:5173/#parts | Catalogue des pièces et quantités |
| 16-historique.png | Ouvrir http://localhost:5173/#history puis filtrer une machine | Analyse des fenêtres historiques |
| 17-alertes.png | Ouvrir http://localhost:5173/#alerts puis filtrer Critique | Journal des incidents et statut de résolution |
| 18-pipeline.png | Ouvrir http://localhost:5173/#pipeline | Supervision de Kafka, Redis et MongoDB |
| 19-tests.png | docker compose exec backend python -m tests.test_pipeline | Validation du pipeline réel, des API et de la déduplication |
| 20-charge.png | docker compose exec backend python -m scripts.benchmark --counts 50 200 500 | Mesures progressives de débit et de latence |
| 21-ml.png | Ouvrir http://localhost:5173/#pipeline et descendre jusqu'à Évaluation Isolation Forest | Évaluation synthétique comparée aux seuils |
| audit-live.png | Temps réel → Pilotage de la simulation, sélectionner une machine et déclencher une surchauffe | Commande temporaire et mesures Kafka reçues |
| audit-alerts.png | Ouvrir le journal, choisir la machine et consulter le nombre d'occurrences | Incidents regroupés, première et dernière détection, statut |
| audit-pipeline.png | Ouvrir Pipeline Big Data et consulter Cohérence des compteurs | Offsets Kafka, mesures Redis et MongoDB, sources et diagnostics |

Pour déclencher une surchauffe contrôlée :

```powershell
docker compose exec producer python -m producer.main --scenario overheat --cycles 3 --machine M-0001
```

Puis consulter le journal des alertes. Répéter avec recovery pour observer la normalisation des valeurs. Le producteur automatique continue en parallèle, donc un nouveau message automatique peut remplacer immédiatement la dernière mesure Redis ; l'incident reste historisé dans MongoDB.
