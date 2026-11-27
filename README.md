# EPISEN — TP Databricks

Trois travaux pratiques progressifs de trois heures pour une introduction au Big
Data avec Spark, PySpark et Databricks. Toutes les données sont **synthétiques et
reproductibles** ; elles ne décrivent aucun patient réel.

## Parcours

| TP | Sujet | Durée |
|---|---|---:|
| [TP1](notebooks/10_tp1_etudiant.py) | Découvrir Databricks et les DataFrames | 3 h |
| [TP2](notebooks/20_tp2_etudiant.py) | Nettoyer, joindre, agréger et comparer les formats | 3 h |
| [TP3](notebooks/30_tp3_etudiant.py) | Construire un mini Lakehouse Bronze/Silver/Gold | 3 h |

Chaque TP possède un corrigé exécutable et une
[fiche enseignant](fiches/).

## Prise en main

1. Importez ou clonez le dépôt dans un **Git folder** Databricks.
2. Attachez un compute compatible PySpark. Serverless convient si l'administrateur
   du workspace le permet.
3. Lancez `notebooks/00_verification_workspace.py`.
4. Ouvrez le notebook étudiant du TP choisi.
5. Pour les écritures, suivez [la préparation du workspace](docs/preparation_workspace.md).

Les notebooks sont au format **Python Databricks source** : les séparateurs
`# COMMAND ----------` et les cellules markdown `# MAGIC` sont reconnus à
l'importation. Ils peuvent également être ouverts comme fichiers Python ordinaires.

## Données

`notebooks/00_generateur.py` construit sans téléchargement :

- une table d'admissions hospitalières ;
- un référentiel de services ;
- des doublons, valeurs nulles, dates invalides et libellés incohérents.

Le profil `small` est le profil par défaut. Le profil `scale_demo` est facultatif
et ne doit pas être lancé sans disposer d'un compute et d'un quota adaptés. Son
volume réel doit être mesuré ; il n'est pas garanti d'atteindre exactement 2 Go
pour tous les formats et taux de compression.

## Limites explicites

- Une pseudonymisation pédagogique ne vaut pas anonymisation.
- Un hachage pédagogique simple ne protège pas des identifiants prévisibles en
  production.
- L'historique Delta du TP3 illustre les transactions et la traçabilité ; il ne
  constitue pas une démonstration complète de chaque propriété ACID.
- Sans autorisation d'écriture Unity Catalog, exécutez les variantes en mémoire.
  Elles n'équivalent pas à un test de persistance Delta.
- Les délais de session, les chemins Unity Catalog et les fonctions disponibles en
  Free Edition doivent être confirmés sur le workspace réel.

## Validation locale

Les notebooks source peuvent être contrôlés hors Databricks avec :

```bash
python3 -m compileall -q notebooks
python3 scripts/check_notebooks.py
```

Ces contrôles statiques ne remplacent pas un essai sur Databricks.
