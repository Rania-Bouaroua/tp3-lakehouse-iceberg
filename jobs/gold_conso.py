"""Job Gold : deux tables d'indicateurs calculées à partir de lake.silver.voitures.

Lancement : docker compose exec spark /opt/spark/bin/spark-submit jobs/gold_conso.py
Chaque table est entièrement recalculée et remplacée en une seule opération (CREATE OR REPLACE) :
le job est idempotent, et un lecteur voit soit l'ancienne version, soit la nouvelle, jamais un mélange.
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("gold_conso").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

# 1. Consommation moyenne par origine et par année
spark.sql("""
    CREATE OR REPLACE TABLE lake.gold.conso_par_origine USING iceberg AS
    SELECT origine,
           annee,
           count(*)                          AS nb_modeles,
           round(avg(conso_l100), 2)         AS conso_moy_l100,
           round(avg(puissance), 0)          AS puissance_moy_ch,
           round(avg(poids * 0.4536), 0)     AS poids_moy_kg
    FROM lake.silver.voitures
    GROUP BY origine, annee""")

# 2. Les trois modèles les plus sobres de chaque année
spark.sql("""
    CREATE OR REPLACE TABLE lake.gold.top_sobres USING iceberg AS
    SELECT annee, rang, nom, origine, conso_l100
    FROM (SELECT annee, nom, origine, conso_l100,
                 row_number() OVER (PARTITION BY annee ORDER BY conso_l100) AS rang
          FROM lake.silver.voitures)
    WHERE rang <= 3""")

spark.sql("""SELECT origine, min(annee) AS de, max(annee) AS a, sum(nb_modeles) AS modeles,
                    round(avg(conso_moy_l100), 2) AS conso_l100
             FROM lake.gold.conso_par_origine GROUP BY origine ORDER BY conso_l100""").show()

spark.stop()
