# Décisions d'architecture

## 1. Architecture medallion (bronze -> silver -> gold)
- **Bronze** : données brutes, sans transformation, avec date et source d'ingestion.
  On peut toujours rejouer les traitements depuis cette couche.
- **Silver** : données typées, normalisées, dédoublonnées ; lignes invalides écartées.
- **Gold** : tables métier agrégées, prêtes pour la BI.

## 2. Données synthétiques générées par Spark
Les données bancaires réelles sont confidentielles. Le jeu de données est généré
par Spark (`spark.range` + fonctions aléatoires avec graine), donc reproductible,
volumineux et sans téléchargement. Des défauts sont injectés volontairement
(doublons, montants absents ou négatifs, libellés mal formatés).

## 3. Parquet en local, Delta sur Databricks
Le code de transformation est identique ; seule l'écriture change
(`parquet()` en local, `saveAsTable()` en Delta sur Databricks).

## 4. Partitionnement par mois (`tx_month`)
Les requêtes métier filtrent presque toujours sur une période. Partitionner par mois
permet à Spark de ne lire que les dossiers utiles (partition pruning) sans créer
une multitude de petits fichiers (ce que ferait un partitionnement par jour).

## 5. Broadcast des dimensions
Clients (50 000 lignes) et commerçants (2 000 lignes) sont petits : ils sont diffusés
à chaque exécuteur, ce qui évite de redistribuer les transactions. Voir `benchmark.md`.

## 6. `try_cast` plutôt que `cast`
Avec le mode ANSI (actif par défaut sur Databricks serverless), un `cast` sur une valeur
invalide fait échouer le job. `try_cast` renvoie NULL et la ligne est écartée en silver.

## 7. Transformations écrites comme des fonctions pures
Chaque fonction reçoit un DataFrame et en renvoie un autre, sans lecture ni écriture.
Elles sont donc testables avec pytest sur de petits jeux de données construits à la main.

## 8. Pas de `cache()` dans le pipeline
Le cache n'est pas disponible sur le calcul serverless de Databricks. Le pipeline relit
plutôt les couches déjà écrites, ce qui fonctionne partout.
