# TP3 : du bronze au lakehouse (Iceberg, Hive Metastore, Spark, DuckDB)

TP3 du module Big Data et IA (UIR, Génie Informatique, 2026/2027). Ce TP prolonge le flux NiFi du TP2 ([nifi-tp2-flows](https://github.com/Rania-Bouaroua/nifi-tp2-flows)) : le bronze Parquet déposé dans MinIO devient un lakehouse Apache Iceberg.

## Architecture
- **MinIO** : stockage objet. Les buckets `bronze` et `lakehouse` ; l'API est sur le port 9010, la console sur 9011.
- **Hive Metastore 4.2.1** : catalogue rangé dans MySQL, avec l'API REST Iceberg sur le port 9181.
- **Spark 3.5.9 (PySpark)** : deux jobs écrivent des tables Iceberg.
  - `jobs/silver_voitures.py` : `lake.silver.voitures`. Le job déduplique le bronze puis fait un MERGE sur un identifiant stable ; il est idempotent.
  - `jobs/gold_conso.py` : `lake.gold` ; agrégats de consommation.
- **DuckDB 1.5.6** : lit les mêmes tables depuis le poste (`duckdb/init.sql`).

## Résultats
- Le bronze contient 126 objets et 49 440 lignes, pour 398 voitures distinctes.
- Silver compte 398 voitures, puis 408 après le lot de mises à jour. Le MERGE applique les corrections sans créer de doublon.
- Les tables Iceberg montrent leurs instantanés, le time travel et le copy-on-write (fichiers réécrits par partition).

## Lancer
```
docker compose up -d
docker compose exec spark /opt/spark/bin/spark-submit /opt/tp3/jobs/silver_voitures.py
```
`duckdb.exe` n'est pas versionné : il se télécharge depuis les releases de DuckDB (v1.5.6). Les données ne sont pas versionnées non plus : elles sont dans les volumes Docker.

