# Résultats mesurés — 23 décembre 2026

Les mesures de cette page correspondent à la version initiale. L'audit ultérieur, la migration des incidents, les contrôles des compteurs et les nouveaux essais figurent dans [AUDIT_FINAL.md](AUDIT_FINAL.md).

## Environnement

Docker Desktop 4.102.0, moteur Linux 29.10.1, Docker Compose 5.8.1, Python 3.11.9, Node.js 24.15.0 (local), conteneur Node.js 22.14.0. Images Kafka 3.9.1, Redis 7.4.2 et MongoDB 7.0.16. 12 machines, cycle de 2 secondes, fenêtre de 60 secondes. Le port Redis hôte est 16379 suite à un conflit avec 6379.

## Tests exécutés

| Vérification | Résultat observé |
|---|---|
| Kafka, Redis, MongoDB démarrés | Healthy, topic accessible, PONG, ping MongoDB ok:1 |
| Producteur | 12 événements livrés par cycle dans les logs |
| Redis Streams | XLEN = 516 lors du contrôle initial |
| Documents agrégés | 25 lors du contrôle initial |
| API CRUD | Codes 201, 200, 409 attendus et suppression des éléments tests |
| Surchauffe | Événement a65f9c7b-8a46-4cd9-a9f3-fef113adfb03, 92,51 °C, alerte critique vérifiée |
| Déduplication | Deux envois du même UUID, une mesure agrégée |
| Message invalide | Message conservé dans le flux dead-letter |
| Statistiques et résolution | Historique, total de mesures, changement de statut résolu validés |
| React | TypeScript et compilation Vite réussis ; huit pages et actualisation via navigateur Edge headless |
| CRUD React | Création, modification, suppression d'un ouvrier test |
| Responsive | Largeur 390 px, absence de débordement horizontal mesurée, aucune erreur JavaScript |
| Interruption MongoDB | Événement 6db29e52-0250-4978-aae3-a100c5ea89ce envoyé pendant arrêt, agrégat et alerte retrouvés après reprise |
| Persistance Redis et MongoDB | Même UUID retrouvé dans les deux bases après redémarrage ; 2 324 entrées du stream Redis observées au contrôle |
| Six scénarios | Normal et retour à la normale sans alerte, surchauffe, vibration, ralentissement et arrêt avec leur alerte prévue |
| Redéploiement FastAPI | Après correction du DNS Nginx, recréation du backend seul, huit conteneurs démarrés et réponse `/api/health` via Nginx à nouveau `up` |

### Reproduire la reprise

Le script conserve un événement de test dans le conteneur backend entre les trois phases. Les commandes ciblent uniquement les services de SmartFactory-IoT.

```powershell
docker compose exec backend python -m scripts.recovery prepare
docker compose stop mongo
docker compose exec backend python -m scripts.recovery send
docker compose up -d --wait mongo
docker compose exec backend python -m scripts.recovery verify
docker compose restart redis mongo
docker compose up -d --wait redis mongo
docker compose exec backend python -m scripts.recovery verify
```

## Charge progressive avant activation d'Isolation Forest

Commande : `docker compose exec backend python -m scripts.benchmark --counts 50 200 500`.

Le script envoie des lots identifiés par UUID, attend que chaque identifiant figure dans un agrégat MongoDB, puis mesure la durée totale. Les latences correspondent au temps écoulé entre l'horodatage de la mesure simulée et l'ingestion dans Redis, incluant l'attente côté Kafka. Le producteur automatique tourne simultanément. Il s'agit d'un test par rafales sur un seul poste.

| Taille du lot | Livraison Kafka (s) | Bout en bout (s) | Débit bout en bout (msg/s) | Latence Redis moyenne (ms) | Médiane (ms) | Max (ms) |
|---:|---:|---:|---:|---:|---:|---:|
| 50 | 0,017 | 2,051 | 24,38 | 749,33 | 512,37 | 2002,93 |
| 200 | 0,022 | 5,875 | 34,04 | 2657,04 | 2470,52 | 5563,30 |
| 500 | 0,033 | 10,804 | 46,28 | 5459,45 | 5546,21 | 10694,82 |

Toutes les mesures des lots ont été retrouvées dans MongoDB (50/50, 200/200, 500/500). La hausse de la latence indique une attente croissante des événements pendant les rafales. Les commits Kafka synchrones, l'AOF synchronisé et les écritures unitaires MongoDB privilégient la cohérence et la simplicité pédagogique. Les résultats dépendent de la charge, des ressources Docker et du poste.

## Évaluation Isolation Forest

Après validation du pipeline obligatoire, la version facultative a été déployée et le test d'intégration complet a été réexécuté. Une mesure de surchauffe à 90,81 °C (UUID 39c569b1-bdf7-4037-81ef-01f8c65bbb67) a obtenu un score Isolation Forest positif, une alerte de seuil, et un agrégat ML unique. Le modèle sauvegardé a évalué 600 exemples distincts des 1 500 mesures normales d'entraînement.

| Méthode | Vrais négatifs | Faux positifs | Faux négatifs | Vrais positifs | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Isolation Forest | 194 | 6 | 119 | 281 | 97,91 % | 70,25 % | 0,818 |
| Seuils | 200 | 0 | 0 | 400 | 100 % | 100 % | 1,000 |

Isolation Forest a détecté 39 surchauffes, 42 vibrations anormales, 100 ralentissements et 100 arrêts sur 100 mesures de chaque scénario. Il a aussi classé 5 mesures normales et 1 retour à la normale comme anormaux. Les seuils obtiennent 100 % dans cette expérience car les scénarios anormaux sont générés pour les franchir. Ces résultats sont spécifiques au simulateur ; le modèle ne constitue pas une validation de maintenance prédictive industrielle.

Le dernier test d'intégration vérifie la cohérence du score et de la prédiction sur une surchauffe simulée, ainsi que la détection d'un arrêt simulé. Cela respecte les faux négatifs observés sur le jeu d'évaluation. Les deux événements ont été enregistrés dans Redis et MongoDB, et le test a réussi.

Le test navigateur final a confirmé l'affichage des résultats ML, des huit pages, de l'actualisation et des opérations CRUD testées.

## Charge progressive avec Isolation Forest activé

La même commande a été exécutée sur la version finale avec prédiction par événement. Chaque lot a été intégralement retrouvé dans MongoDB.

| Taille du lot | Livraison Kafka (s) | Bout en bout (s) | Débit (msg/s) | Latence Redis moyenne (ms) | Médiane (ms) | Max (ms) |
|---:|---:|---:|---:|---:|---:|---:|
| 50 | 0,018 | 2,077 | 24,07 | 944,51 | 927,04 | 1967,87 |
| 200 | 0,017 | 9,112 | 21,95 | 4150,33 | 3849,10 | 8884,24 |
| 500 | 0,027 | 24,608 | 20,32 | 13983,19 | 14372,68 | 24501,84 |

À 500 événements, le temps de traitement et la latence moyenne ont augmenté avec la prédiction individuelle. La cadence normale du simulateur est d'environ 6 événements/s. Pour un test de charge centré sur les bases et le transport, désactiver le ML avec `ML_ENABLED=false`. Les deux essais ont été réalisés à des moments différents et ne constituent pas une mesure isolée de la consommation CPU du modèle.

## Captures

Trois captures réelles ont été enregistrées lors des tests Edge dans `captures/11-dashboard.png`, `captures/12-live.png` et `captures/21-ml.png`. Les autres captures peuvent être reproduites à partir du guide.
