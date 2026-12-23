# Audit final de SmartFactory-IoT — 23 décembre 2026

## Périmètre

Audit de l'application existante, avec conservation de Kafka, Redis Streams, MongoDB, FastAPI, React, des huit pages et du modèle Isolation Forest sauvegardé. Les corrections portent sur la corrélation d'incidents, les compteurs, l'instrumentation, le pilotage des scénarios et la lisibilité.

## 1. Incidents industriels

L'ancien agrégateur créait un document par UUID et type d'anomalie. Désormais, une condition continue (machine + type) correspond à un incident actif unique. Les UUID des occurrences sont conservés pour garantir l'idempotence, avec `occurrence_count`, `first_detected_at`, `last_detected_at`, `status`, `active` et, le cas échéant, `resolved_at` et `recovered_at`.

- La même condition répétée incrémente le compteur. Un UUID rejoué ne l'incrémente pas.
- La résolution manuelle acquitte l'incident même si la condition est toujours présente. L'incident continue de compter les occurrences jusqu'au retour à la normale.
- Une mesure qui ne détecte plus cette condition clôt l'épisode et résout automatiquement un incident encore ouvert. Une véritable récidive ouvre un nouveau document.

### Migration réelle de l'historique

Le 23 décembre, avant l'audit, un premier instantané a montré 6 760 alertes unitaires. Le simulateur a continué à émettre pendant le développement. À la migration effective de 17:04:22 UTC, **7 225 documents originaux ont été archivés intégralement dans `alert_occurrences_archive` et regroupés en 934 incidents historiques**, soit environ 87,1 % de documents d'incident en moins pour cet historique. Le nombre de documents unitaires restant dans `alerts` est devenu zéro.

L'ancien historique ne contient pas les événements normaux associés à chaque occurrence. Pour le regrouper, la migration utilise un écart maximal de 10 secondes avec la configuration de 2 secondes (ou trois cycles si cette durée est supérieure). Les groupes historiques reprennent le statut de leur dernière occurrence et sont distingués des conditions actives. Les documents originaux et leurs statuts individuels sont préservés intégralement dans l'archive. La migration enregistre son bilan dans `metadata` sous `incident_migration_v1`.

## 2. Cohérence des compteurs

| Premier instantané avant migration | Valeur |
|---|---:|
| Livraisons confirmées du simulateur | 18 864 |
| Événements uniques acceptés dans Redis | 20 372 |
| Mesures agrégées dans MongoDB | 20 372 |
| Écarts Redis / MongoDB | 0 |
| Entrées Redis retenues | 20 372 |
| Messages invalides retenus | 5 |

La différence de 1 508 entre simulateur et Redis correspond aux événements d'autres producteurs, notamment les 1 500 événements des deux séries historiques de tests de charge. Les anciens JSON ne portaient pas de source précise : une attribution individuelle de tout cet historique serait spéculative. Les nouveaux événements portent une source contrôlée (`simulator`, `manual_demo`, `benchmark`, `integration_test`, `recovery_test`). Les anciens événements sans champ de source sont identifiés `legacy_unspecified`.

Le compteur du producteur est incrémenté pour ses livraisons Kafka confirmées quand Redis est accessible. Le compteur Redis est incrémenté une seule fois par événement accepté, tandis que Kafka contient aussi les doublons et messages invalides. Les positions finales et confirmées sont lues par partition. Le nombre de mesures MongoDB est la somme des `measurement_count` de toutes les fenêtres, le nombre de fenêtres étant une unité différente. Les trois lectures sont indépendantes et des écarts momentanés sont possibles pendant les écritures.

La rétention de Redis peut réduire `XLEN` au fil du temps, tandis que les compteurs cumulatifs continuent d'augmenter. Les incidents regroupés comptent les occurrences par type, tandis que `anomaly_count` compte les mesures avec au moins une anomalie.

## 3. Débit, latence et messages invalides

- Débit récent = nombre d'événements uniques inscrits pendant les 60 secondes complètes précédant la seconde courante selon l'horloge Redis, divisé par 60. Le temps partiel de la seconde courante est exclu.
- Latence d'ingestion = heure Redis juste avant XADD moins timestamp UTC de génération. Elle comprend le transport, l'attente Kafka et les traitements avant Redis (validation, seuils, prédiction). Un horodatage futur est compté comme écart d'horloge et exclu de la moyenne. Le dashboard affiche la moyenne récente avec le nombre d'échantillons et la moyenne depuis l'instrumentation.
- Le benchmark mesure séparément la durée d'envoi et le temps monotone entre le début de l'envoi du lot et la présence de tous les UUID dans MongoDB. Le débit bout en bout est le nombre d'UUID retrouvés divisé par cette durée. Les événements sont générés avant ce chronomètre ; la latence Redis comprend donc également le temps d'attente après leur génération.

Les cinq anciens messages invalides retenus contenaient exactement `{invalid JSON`, la chaîne injectée volontairement par le test d'intégration. Les nouveaux messages invalides de test portent le header Kafka `source=integration_test`, conservé dans le journal de diagnostic avec l'offset, la partition, l'heure et la raison. L'inscription du diagnostic, du compteur invalide et de l'offset Redis est atomique. Un doublon d'UUID sur un nouvel offset est compté séparément d'un rejeu du même offset.

## 4. Simulation et lisibilité

Dans la page Temps réel, choisir une machine active, une surchauffe, une vibration, un arrêt ou un retour à la normale, et une durée de 10 à 120 secondes. Le backend écrit une commande temporaire dans Redis, puis le simulateur la lit au cycle suivant et publie les mesures sur le topic Kafka existant. Ces événements sont identifiés `manual_demo`. Le retour à la normale ou l'expiration de la commande permet le retour au scénario de fond. Le panneau distingue l'accusé de réception de la commande et la mesure réellement reçue.

Les graphiques utilisent les unités métier (pièces, °C, mm/s, tr/min, pièces/min), des dates/horaires détaillés, des infobulles avec le nom de machine ou le nombre de mesures, et des secondes pour les mesures en direct. Les tableaux et indicateurs s'adaptent à leur largeur. Les grands tableaux bénéficient d'un défilement interne sur petit écran.

## 5. Isolation Forest

Les résultats sauvegardés restent identiques : précision 97,91 %, rappel 70,25 %, F1 0,818. Les seuils ont atteint 100 % sur les 600 exemples, car les scénarios de test ont été définis précisément à partir des seuils métier. Isolation Forest apprend uniquement les distributions normales et évalue les points dans l'espace des cinq caractéristiques, avec une contamination de 3 %. Il a détecté 281 anomalies sur 400 et produit 6 faux positifs sur 200 mesures normales. Les surchauffes (39/100) et vibrations (42/100) sont plus difficiles pour ce modèle que les ralentissements et arrêts (100/100 chacun). Les scores mesurent cette expérience synthétique et ne constituent pas une validation sur des équipements réels.

Les méthodes et résultats d'origine restent dans [RESULTATS_TESTS.md](RESULTATS_TESTS.md).

## 6. Nouveaux essais de charge

Le test progressif a été relancé avec Isolation Forest actif, sur une machine de démonstration dédiée et inactive pour le simulateur automatique. Les 750 événements portent la source Kafka `benchmark`. Le catalogue temporaire est nettoyé à la fin et l'historique agrégé garde le nom de la machine de test.

| Lot | Livraison Kafka (s) | Bout en bout (s) | Débit bout en bout (msg/s) | Latence Redis moyenne (ms) | Médiane (ms) | Maximum (ms) |
|---:|---:|---:|---:|---:|---:|---:|
| 50 | 0,011 | 1,040 | 48,07 | 459,10 | 442,87 | 920,68 |
| 200 | 0,017 | 3,620 | 55,24 | 1754,99 | 1730,23 | 3496,34 |
| 500 | 0,041 | 9,119 | 54,83 | 4464,07 | 4347,12 | 9016,40 |

Les 750 événements ont été retrouvés dans MongoDB, avec 750 échantillons de latence valides dans Redis. Ce nouvel essai a été réalisé après l'audit, avec une source dédiée. Les conditions de charge et la méthode précise de mesure Redis diffèrent de celles de l'essai initial. Les valeurs ne permettent pas d'attribuer les écarts de débit à une seule modification de code.

## 7. Vérifications effectuées

Les tests d'intégration ont été relancés avec succès après la migration et après recréation des services. Ils vérifient les CRUD, les six scénarios, la validation et le journal des messages invalides, les doublons UUID, les agrégats, les compteurs par source, la résolution manuelle persistante, la clôture automatique et la récidive. La comparaison exhaustive des couples UUID/type confirme que les 7 225 alertes archivées correspondent exactement aux 7 225 occurrences des 934 groupes historiques. L'archive et le bilan de migration sont restés identiques après redémarrage.

La reprise MongoDB a été réexécutée : pendant l'arrêt temporaire de MongoDB, l'événement `263226a4-462a-4e18-a72f-b412ec14d2d0` a été livré à Kafka. À la reprise, le script a retrouvé sa mesure agrégée et son incident `incident:263226a4-462a-4e18-a72f-b412ec14d2d0:overheat`.

Le test Edge headless a été réexécuté sur la version finale. Les huit pages ont été contrôlées à 100 % aux largeurs 1440, 1366, 1280 et 390 pixels (32 vérifications). À chaque largeur desktop, aucun tableau n'a nécessité de défilement horizontal. À 390 px, les tableaux larges défilent à l'intérieur de leur conteneur, sans débordement global. Aucun indicateur numérique tronqué ni erreur JavaScript n'a été observé. Le test a aussi vérifié l'actualisation du UUID et de l'heure affichés, les secondes des axes, l'infobulle avec unités, le CRUD ouvrier et le déclenchement des quatre scénarios via l'interface, avec incidents répétés regroupés et résolution lors du retour à la normale. Les huit captures réelles `audit-*.png` correspondent au viewport 1366 × 768 à 100 %.

## 8. Réconciliation finale stabilisée

Après les tests de navigateur, de charge et de reprise, le simulateur a été brièvement mis en pause. Le consommateur et l'agrégateur ont terminé leur traitement, puis le script d'audit a lu les compteurs. Le simulateur a été repris immédiatement.

| Contrôle stable | Valeur mesurée |
|---|---:|
| Offsets de fin Kafka (3 partitions, débuts à zéro) | 29 447 |
| Offsets confirmés Kafka | 29 447 |
| Événements acceptés Redis | 29 431 |
| Mesures agrégées MongoDB | 29 431 |
| Écart Redis − MongoDB | 0 |
| Retard Kafka, retard et pending Redis | 0 / 0 / 0 |
| Livraisons confirmées du simulateur | 27 156 |
| Entrées du Redis Stream encore retenues | 22 243 |
| Incidents MongoDB / occurrences | 1 267 / 9 743 |
| Messages invalides retenus | 7 |

Le contrôle a relevé quatre conditions actives. Les groupes historiques dont l'ancien statut était ouvert restent consultables comme tels ; le filtre Condition distingue ces groupes des incidents actifs actuels.

Les 16 offsets Kafka supplémentaires incluent les 6 rejets instrumentés depuis l'audit (4 doublons et 2 messages invalides). L'écart historique de 10 est compatible avec les cinq anciens messages invalides et les doublons injectés par les anciens tests, qui ne disposaient pas encore de compteur dédié.

| Sources acceptées depuis l'audit | Événements |
|---|---:|
| Simulateur de fond / CLI | 6 956 |
| Pilotage manuel | 40 |
| Tests d'intégration | 16 |
| Banc de charge | 750 |
| Test de reprise | 1 |
| **Total** | **7 763** |

L'écart total entre les 29 431 événements Redis et les 27 156 livraisons du simulateur est de 2 275. Il se décompose exactement en 1 508 événements supplémentaires historiques et 767 événements nouveaux des tests (750 + 16 + 1). Les 40 mesures de pilotage manuel sont produites et confirmées par le simulateur. Les deux nouveaux messages invalides portent explicitement la source `integration_test`.

Contrôles de métriques : 360 événements dans la fenêtre complète de 60 secondes, soit **6,00 msg/s**. La moyenne depuis l'audit est de 1 784,56 ms sur 7 763 mesures valides, incluant les rafales et les interruptions. La comparaison de 100 latences enregistrées avec l'identifiant temporel Redis du Stream a donné un écart absolu maximal de **0,983 ms**, dû à la précision milliseconde des IDs du Stream. Le nombre d'écarts d'horloge est de zéro.

Commande de reproduction de la réconciliation, avec reprise garantie du simulateur :

```powershell
docker compose pause producer
try { docker compose exec -T backend python -m scripts.audit_counters }
finally { docker compose unpause producer }
```

La réconciliation compare les totaux de mesures agrégées et acceptées, la somme des sources, les dispositions Kafka, les échantillons de latence, les 100 entrées récentes et la fenêtre de débit. Ces valeurs sont un instantané daté et évoluent lorsque le simulateur reprend.
