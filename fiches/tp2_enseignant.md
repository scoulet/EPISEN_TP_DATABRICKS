# Fiche enseignant — TP2

## Objectifs

- Mesurer les défauts avant transformation.
- Typer et normaliser des colonnes.
- Dédupliquer avec une fenêtre.
- Effectuer une jointure gauche explicable.
- Séparer données valides et rejets sans perte.
- Construire des agrégats, puis comparer CSV et Parquet sans promesse de
  performance non mesurée.

## Déroulé — 180 minutes

| Exercice | Durée | Intention |
|---|---:|---|
| Diagnostic initial | 20 min | Compter les anomalies et motiver le nettoyage |
| Typage et nulls | 35 min | Dates invalides et normalisation |
| Déduplication | 25 min | `Window` et choix documenté |
| Jointure | 30 min | Référentiel et rejet des codes inconnus |
| Règles métier et rejets | 25 min | Complément logique, aucune ligne perdue |
| Agrégations | 20 min | Volumes et durées de séjour |
| Partitions et formats | 15 min | Différencier mémoire et stockage |
| Bilan | 10 min | Reformulation pédagogique |
| **Total** | **180 min** | |

## Points à expliquer

- Une valeur nulle peut venir de la source ou d'un échec de typage.
- Une casse incohérente produit des groupes métiers différents.
- Le choix d'une ligne parmi des doublons doit être défini ; le jeu ici contient
  des doublons exacts pour simplifier.
- Une jointure gauche rend les codes inconnus visibles ; une jointure interne les
  éliminerait immédiatement.
- Les rejets servent de file d'attente d'analyse, pas de poubelle opaque.
- `repartition(4, ...)` organise un plan ; `partitionBy(...)` lors de l'écriture
  organise des répertoires.
- CSV est textuel et nécessite un schéma à la lecture. Parquet est colonnaire,
  typé et compresse ses colonnes. Mesurer temps/taille avant toute conclusion.

## Erreurs fréquentes

| Symptôme | Cause | Réponse |
|---|---|---|
| Toutes les dates passent à `NULL` | Mauvais format fourni | Afficher quelques exemples et vérifier `yyyy-MM-dd` |
| Comptage de rejets incohérent | Négation d'un prédicat nullable | Utiliser `~valid_rule | valid_rule.isNull()` |
| Doublons subsistent | Fenêtre non partitionnée par l'identifiant | Inspecter `partitionBy("admission_id")` |
| Jointure multiplie les lignes | Référentiel non unique | Contrôler d'abord l'unicité des services |
| Parquet n'est pas « plus rapide » dans le test | Jeu trop petit et caches différents | Expliquer les biais, ne pas généraliser |

## Réponses attendues

- Le comptage initial montre des doublons via `rows > distinct_admissions`.
- `to_date` retourne `NULL` pour les dates impossibles.
- L'identifiant d'admission doit être unique après la fenêtre.
- Le test de conservation est :
  `valid_admissions.count() + rejected_admissions.count() == enriched.count()`.

## Vérification enseignant

Exécuter `21_tp2_corrige.py`. La section d'écriture reste facultative mais doit
être testée sur le volume cible avant la séance. Le profil volumétrique ne fait
pas partie de l'exercice chronométré.
