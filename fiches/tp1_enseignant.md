# Fiche enseignant — TP1

## Objectifs

- Naviguer dans un notebook Databricks et exécuter une cellule.
- Distinguer action et transformation Spark.
- Construire et décrire un DataFrame.
- Sélectionner, filtrer, enrichir et agréger.
- Expliquer les limites d'une lecture CSV et effectuer une relecture quand le
  workspace le permet.

## Déroulé — 180 minutes

| Exercice | Durée | Intention |
|---|---:|---|
| Prise en main | 15 min | Compute, cellules, ordre d'exécution |
| Premier DataFrame et filtre | 30 min | Schéma, lignes, colonnes et `filter` |
| Chargement du fil rouge | 25 min | Génération, action `count`, lazy evaluation |
| Sélection et filtrage | 35 min | Réduction de colonnes puis de lignes |
| Ajout d'une catégorie | 25 min | Immutabilité et `withColumn` |
| Écriture/relecture | 30 min | Persistance optionnelle et schéma CSV |
| Défi et bilan | 20 min | Agrégation sans collecte globale |
| **Total** | **180 min** | |

## Points à expliquer

- `spark` est la session Spark déjà fournie par Databricks.
- Un DataFrame décrit un calcul distribué, pas un résultat Python immédiatement
  matérialisé.
- `.collect()` ramène des lignes au driver ; l'utiliser sur l'intégralité d'un grand
  jeu est dangereux.
- L'évaluation différée permet à Spark d'optimiser un plan, sans rendre les
  actions gratuites.
- Les identifiants `PAT-SYN-*` sont artificiels et ne correspondent à aucun patient.
- CSV est interopérable mais ne porte pas naturellement un schéma Spark robuste.

## Erreurs fréquentes

| Symptôme | Diagnostic probable | Réponse pédagogique |
|---|---|---|
| Une variable n'existe pas | Cellules exécutées hors ordre | Redémarrer le kernel et relancer depuis le haut |
| `AnalysisException` sur une colonne | Nom absent ou faute de casse | Afficher `df.columns`, puis `printSchema()` |
| Résultat inchangé après `filter` | Le résultat n'a pas été affecté | Montrer que les DataFrames sont immuables |
| `display` très lent | Trop de données ou action large | Commencer par `limit` |
| Écriture refusée | Droits Unity Catalog absents | Activer le repli et ne pas attribuer l'échec à Spark |
| `reloaded` a des types différents | CSV relu avec inférence absente/incorrecte | Montrer le schéma appris à la lecture |

## Corrections rapides

- `large_services = discovery.filter(F.col("beds") > 10)`
- `young_admissions = admissions.select(...).filter(F.col("age") < 30)`
- `classified = admissions.withColumn("age_group", F.when(...))`
- `service_counts = admissions.groupBy("service_code").agg(F.count("*").alias("n"))`

## Vérification enseignant

Exécuter `11_tp1_corrige.py` sur un compute réel. Valider séparément
`WRITE_ENABLED = True` avec des noms de catalogue, schéma et volume réels. Cette
compatibilité n'est pas prouvée par le contrôle statique local.
