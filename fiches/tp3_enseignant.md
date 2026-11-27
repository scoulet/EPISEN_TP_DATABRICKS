# Fiche enseignant — TP3

## Objectifs

- Attribuer une responsabilité claire à Bronze, Silver et Gold.
- Construire un pipeline de bout en bout avec des rejets explicites.
- Écrire en Delta quand un volume est disponible.
- Observer une mise à jour et son historique.
- Exprimer une qualité mesurable et réduire les données personnelles dans une vue.

## Déroulé — 180 minutes

| Exercice | Durée | Intention |
|---|---:|---|
| Architecture et configuration | 15 min | Responsabilités et capacité du workspace |
| Bronze | 25 min | Conservation fidèle et traçabilité d'ingestion |
| Silver | 35 min | Contrat, déduplication, jointure et rejets |
| Gold | 25 min | Granularité d'un indicateur |
| Mise à jour Delta | 25 min | Transaction et historique |
| Qualité et confidentialité | 35 min | Contrôles et minimisation |
| Bilan | 20 min | Architecture, ACID, gouvernance |
| **Total** | **180 min** | |

## Points à expliquer

- Bronze/Silver/Gold sont d'abord des niveaux de qualité et de responsabilité.
  Les chemins ou tables séparés en sont une matérialisation possible.
- Un rejet est une donnée à diagnostiquer. Conserver sa raison d'échec serait une
  évolution utile en production.
- Le journal Delta ajoute historique et transactions aux fichiers de données.
- L'exemple observe une transaction et son historique ; il ne démontre pas à lui
  seul isolation, atomicité et récupération dans tous les scénarios.
- La pseudonymisation réduit l'exposition de l'identifiant direct, mais un hachage
  prévisible reste vulnérable aux attaques par dictionnaire.
- Une vue Gold utile ne doit contenir que les colonnes nécessaires à son usage.

## Repli sans permissions

Garder `WRITE_ENABLED = False` et exécuter toutes les règles en mémoire. Ne pas
présenter ce mode comme une vérification de persistance, de concurrence ou
d'ACID. Le repli conserve les objectifs de transformation et de qualité.

## Erreurs fréquentes

| Symptôme | Cause | Réponse |
|---|---|---|
| `review_status` absent au `UPDATE` | Colonne ajoutée après l'écriture | Ajouter le statut à `silver_df` avant le premier `save` |
| Erreur DeltaTable/Delta | Compute ou workspace ne fournit pas l'intégration | Utiliser le repli et signaler la limite |
| Écriture refusée | Catalogue/volume ou droits incorrects | Ne jamais tester dans un chemin partagé arbitraire |
| `gold_safe` conserve un identifiant direct | Sélection trop large | Sélectionner explicitement les colonnes finales |
| Les étudiants parlent d'anonymisation | Confidentialité confondue avec hachage | Discuter réidentification, accès, secret et contexte |

## Contrôles attendus

- `valid + rejected == deduplicated`.
- Aucun `admission_id` dupliqué en Silver.
- Aucune date ou service nul en Silver.
- Aucun `patient_token` dans la vue pseudonymisée.
- En mode Delta : au moins deux versions après l'écriture puis la mise à jour.

## Vérification enseignant

Exécuter `31_tp3_corrige.py` sur le compute ciblé. Tester séparément les chemins
Unity Catalog avec un compte étudiant et un compte enseignant. La démonstration
de mise à jour et l'historique dépendent du support Delta réel du workspace.
