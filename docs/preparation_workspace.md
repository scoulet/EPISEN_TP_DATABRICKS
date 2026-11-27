# Préparer le workspace Databricks

## Déploiement sans credentials cloud

1. Importez le dépôt comme **Git folder** depuis l'URL GitHub.
2. Ouvrez `notebooks/00_verification_workspace.py`.
3. Attachez un compute autorisé par votre établissement.
4. Exécutez toutes ses cellules.

Il n'est pas nécessaire de créer un cluster classique, un mount DBFS ou des
credentials AWS/Azure/GCP.

## Préparer Unity Catalog, si l'enseignant dispose des droits

Choisissez un catalogue et un schéma dédiés. L'administrateur peut par exemple
créer un volume `episen_tp` et accorder aux étudiants les droits d'utiliser le
catalogue, le schéma et le volume.

Dans les notebooks, renseignez :

```python
CATALOG_NAME = "workspace"
SCHEMA_NAME = "episen"
VOLUME_NAME = "tp"
STUDENT_ID = "etudiant_01"
```

Chaque étudiant doit écrire dans son sous-dossier :
`/Volumes/<catalogue>/<schéma>/<volume>/<student_id>`.

Ne lancez jamais `DROP`, `overwrite` ou `DELETE` sur une ressource partagée qui ne
porte pas l'identifiant de l'étudiant.

## Repli sans volume ni Delta

- Gardez `WRITE_ENABLED = False`.
- Exécutez les DataFrames, nettoyages, jointures, agrégations et contrôles en
  mémoire.
- Pour TP3, observez une simulation `Bronze/Silver/Gold` avec des DataFrames.
- Signalez aux étudiants que cette variante ne valide ni la persistance, ni
  l'historique Delta, ni les opérations transactionnelles.

## Avant le cours

- Tester la création d'un DataFrame simple et l'usage de `spark`.
- Tester un compte étudiant réel, y compris les droits de lecture/écriture.
- Vérifier la durée réelle des cellules avec `small`.
- Ne pas lancer `scale_demo` pendant une séance ordinaire.
- Mesurer l'espace occupé avant d'annoncer une taille.
