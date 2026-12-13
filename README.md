# Pipeline medallion PySpark · transactions bancaires

Pipeline batch de bout en bout en **PySpark** : ingestion de fichiers bruts, nettoyage
et contrôle qualité, tables métier, et mesure des optimisations Spark.
Exécutable en local (Docker) et sur **Databricks**.

## Contexte
Ce projet reproduit, sur des **données synthétiques**, le type de traitements batch
à forte volumétrie que j'ai développés en environnement bancaire sous Databricks
(agrégations PySpark, optimisation des performances). Les données et le code d'origine
étant confidentiels, aucun élément client n'est utilisé ici : toutes les données sont
générées par Spark.

## Architecture

```
 Générateur Spark (données synthétiques, défauts injectés)
        │
        ▼
 landing/   fichiers CSV bruts
        │   bronze.py  : brut + métadonnées d'ingestion          (Parquet)
        ▼
 bronze/    transactions · customers · merchants
        │   silver.py  : typage, normalisation, rejets, doublons  (Parquet, partition tx_month)
        ▼
 silver/    transactions · customers · merchants
        │   gold.py    : enrichissement (broadcast) + agrégations
        ▼
 gold/      daily_kpis · category_monthly · customer_360
```

## Stack
| Rôle | Outil |
|---|---|
| Traitement | PySpark 3.5 (Python 3.11) |
| Stockage | Parquet (local), Delta Lake (Databricks) |
| Tests | pytest (transformations testées unitairement) |
| Qualité du code | ruff |
| Environnement | Docker (Java 17 + Spark en mode local) |
| CI/CD | GitLab CI auto-hébergé + miroir vers GitHub |
| Cloud | Databricks (notebook fourni) |

## Structure
```
src/medallion/      generate · bronze · silver · gold · benchmark · run_pipeline
tests/              tests pytest des couches silver et gold
notebooks/          notebook Databricks (même code, tables Delta)
docs/               décisions d'architecture et benchmark
results/            métriques de la dernière exécution
```

## Lancer le projet

### En local (Docker)
```bash
make build           # première fois : image Java + PySpark (long)
make test            # tests unitaires
make run             # pipeline complet sur 2 millions de transactions + benchmark
make run ROWS=500000 # autre volume
```

### Sur Databricks (Free Edition)
1. **Workspace → Create → Git folder**, puis colle l'URL de ce dépôt GitHub.
2. Ouvre `notebooks/medallion_databricks`, choisis le calcul serverless, puis **Run all**.
3. Les tables sont créées dans `workspace.medallion` (modifiable avec les widgets).

## Qualité des données
- Rejet des montants absents, négatifs ou non numériques, et des canaux inconnus.
- Normalisation des libellés (espaces, majuscules) et dédoublonnage sur `transaction_id`.
- Tests pytest sur chaque règle, exécutés par la CI GitLab à chaque push.

## Résultats (exécution locale)
| Indicateur | Valeur |
|---|---|
| Transactions reçues (bronze) | @@BRONZE@@ |
| Doublons supprimés | @@DUPLICATES@@ |
| Lignes invalides écartées | @@INVALID@@ |
| Transactions valides (silver) | @@SILVER@@ |
| Tables gold | @@GOLD@@ |
| Durée du pipeline complet | @@DURATION@@ s |

### Optimisation Spark
Requête métier (CA mensuel par catégorie et segment) : **@@NAIVE@@ s → @@OPT@@ s, soit x@@SPEEDUP@@**
grâce au partition pruning, au broadcast join et au column pruning.
Détails : [docs/benchmark.md](docs/benchmark.md).

## Auteur
Aly Soumoutera, Data Engineer · [LinkedIn](https://www.linkedin.com/in/aly-soumoutera-b11638252)
