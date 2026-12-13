# Benchmark : requête naïve vs optimisée

Requête métier : chiffre d'affaires de 2026-03 par catégorie et segment
(jointure transactions x clients x commerçants, 1 974 151 transactions en silver).
Chaque version est exécutée 2 fois ; le meilleur temps est retenu.

| Version | Durée | Réglages |
|---|---|---|
| Naïve | 9.27 s | AQE désactivé, pas de broadcast, 200 partitions de shuffle, filtre sur une colonne calculée |
| Optimisée | 0.29 s | AQE, broadcast des dimensions, 8 partitions, filtre sur la colonne de partition, colonnes utiles seulement |

**Gain : x32.3**

## Pourquoi c'est plus rapide
- **Partition pruning** : le filtre porte sur `tx_month`, la colonne de partition.
  Spark ne lit que le dossier du mois demandé au lieu de toute l'année.
- **Broadcast join** : les tables clients et commerçants sont petites.
  Elles sont copiées sur chaque exécuteur, ce qui évite de redistribuer
  les millions de transactions (shuffle).
- **Column pruning** : seules les colonnes nécessaires sont lues dans le Parquet.
- **Partitions de shuffle adaptées** au volume (8 au lieu de 200 en local).

Mesures réalisées en local (Docker, Spark en mode local) : les valeurs absolues
dépendent de la machine, c'est le rapport entre les deux versions qui compte.
