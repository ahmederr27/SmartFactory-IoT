# Détection d'anomalies facultative

Isolation Forest (Scikit-learn 1.6.1) est entraîné sur 1 500 mesures normales simulées de cinq configurations de machines. Le vecteur contient la température, la vibration, la vitesse relative à la vitesse nominale, la production relative à la cadence nominale et la consommation énergétique. L'algorithme n'utilise pas le nom du scénario comme entrée.

80 arbres, contamination de 3 %, graine 42. L'évaluation utilise une autre graine (1729) et 100 mesures par scénario, soit 600 mesures dont 400 anormales et 200 normales/retour à la normale. Les seuils sont évalués sur les mêmes observations. Les métriques sont précision, rappel, F1 et les quatre valeurs de la matrice de confusion.

Le score affiché correspond à l'opposé de la decision_function. Un score positif indique une anomalie selon le modèle. Les alertes métier restent déclenchées par les seuils. Les données ML sont historisées avec les agrégats et comparées uniquement sur les événements effectivement évalués.

Le premier démarrage entraîne le modèle et le sauvegarde dans le volume Docker `ml_data`. Le fichier généré est exclu de Git. Pour entraîner à nouveau :

```powershell
docker compose exec consumer python -m machine_learning.train
docker compose restart consumer
```

Pour désactiver l'expérimentation, définir `ML_ENABLED=false` dans `.env` et appliquer `docker compose up -d`.

Les distributions de l'entraînement et du test viennent du même simulateur. Ces scores caractérisent l'expérience pédagogique. Une validation sur capteurs réels nécessiterait des observations indépendantes, des périodes de fonctionnement représentatives et des incidents annotés.

Résultats de l'entraînement exécuté le 23 décembre 2026 : précision de 97,91 %, rappel de 70,25 % et F1 de 0,818 pour Isolation Forest. Les seuils atteignent 100 % sur les scénarios conçus pour les franchir. Les matrices de confusion, les performances par scénario et les résultats de charge figurent dans [RESULTATS_TESTS.md](../documentation/RESULTATS_TESTS.md).

Le simulateur fabrique les surchauffes et vibrations au-dessus des limites métier, ainsi que les arrêts et ralentissements correspondant directement aux règles. Les seuils bénéficient donc de cette connaissance a priori. Isolation Forest ajuste ses coupures à la distribution des seuls exemples normaux avec une contamination de 3 %. Il ne connaît ni les seuils métier ni les étiquettes de scénario. Une modification concentrée sur une variable peut rester relativement peu isolée dans l'espace des cinq caractéristiques, ce que suggèrent les 39/100 surchauffes et 42/100 vibrations détectées. Les 100/100 ralentissements et arrêts déplacent davantage les variables de cadence, vitesse et consommation. L'audit conserve le modèle sauvegardé et les résultats mesurés.

[Documentation Isolation Forest 1.6.1](https://scikit-learn.org/1.6/modules/generated/sklearn.ensemble.IsolationForest.html)
