"""Job Silver : du bronze (fichiers Parquet déposés par NiFi) à la table Iceberg lake.silver.voitures.

Lancement : docker compose exec spark /opt/spark/bin/spark-submit jobs/silver_voitures.py
Le job est idempotent : relancé sans nouveau fichier dans le bronze, il ne modifie aucune ligne.
"""
from pyspark.sql import SparkSession, Window, functions as F

spark = SparkSession.builder.appName("silver_voitures").getOrCreate()

# 1. Lire tout le bronze : les fichiers de NiFi (cars) et ceux reçus par le web (web)
bronze = (spark.read
          .option("recursiveFileLookup", "true")
          .parquet("s3a://bronze/cars/", "s3a://bronze/web/")
          .withColumn("fichier", F.col("_metadata.file_path"))
          .withColumn("depose_le", F.col("_metadata.file_modification_time"))
          # Les dossiers japan/ ne contiennent que des copies filtrées (bonus du TP2)
          .filter(~F.col("fichier").contains("/japan/")))

# 2. Nettoyer et normaliser : noms français, année complète, identifiant stable
voitures = bronze.select(
    F.initcap(F.trim("Car")).alias("nom"),
    (F.col("Model") + 1900).alias("annee"),
    F.col("Origin").alias("origine"),
    F.col("MPG").alias("mpg"),
    F.round(235.215 / F.col("MPG"), 2).alias("conso_l100"),
    F.col("Cylinders").alias("cylindres"),
    F.col("Displacement").alias("cylindree"),
    F.col("Horsepower").alias("puissance"),
    F.col("Weight").alias("poids"),
    F.col("Acceleration").alias("acceleration"),
    F.regexp_extract("fichier", r"s3a://bronze/([^/]+)/", 1).alias("source"),
    "fichier", "depose_le")

voitures = (voitures
    .withColumn("id_voiture", F.substring(F.sha2(F.concat_ws("|", F.lower("nom"), "annee", "poids"), 256), 1, 16))
    .withColumn("empreinte", F.sha2(F.concat_ws("|", "mpg", "cylindres", "cylindree", "puissance",
                                                "acceleration", "origine"), 256)))

# 3. Dédoublonner : une seule ligne par voiture, la plus récemment déposée
recent = Window.partitionBy("id_voiture").orderBy(F.col("depose_le").desc(), F.col("fichier").desc())
arrivees = (voitures.withColumn("rang", F.row_number().over(recent))
            .filter("rang = 1").drop("rang", "depose_le"))

# 4. Écrire dans Iceberg : créer la table au premier passage
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
spark.sql("""
    CREATE TABLE IF NOT EXISTS lake.silver.voitures (
        id_voiture STRING, nom STRING, annee INT, origine STRING, mpg DOUBLE, conso_l100 DOUBLE, cylindres INT,
        cylindree DOUBLE, puissance INT, poids INT, acceleration DOUBLE,
        source STRING, fichier STRING, empreinte STRING)
    USING iceberg
    PARTITIONED BY (origine)""")

# 5. Ne garder que les voitures nouvelles ou modifiées (même id, empreinte différente)
connues = spark.table("lake.silver.voitures").select("id_voiture", "empreinte")
changements = arrivees.join(connues, ["id_voiture", "empreinte"], "left_anti")
nb = changements.count()

# 6. Fusionner (MERGE) : mise à jour si la voiture existe, insertion sinon
if nb == 0:
    print("Aucune voiture nouvelle ou modifiée : la table n'est pas touchée")
else:
    changements.createOrReplaceTempView("changements")
    spark.sql("""
        MERGE INTO lake.silver.voitures AS cible
        USING changements AS src
        ON cible.id_voiture = src.id_voiture
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

# 7. Bilan : volume du bronze, de la table, et ce que le dernier instantané a changé
print(f"Bronze : {bronze.count()} lignes lues, {arrivees.count()} voitures distinctes, {nb} à fusionner")
spark.sql("SELECT count(*) AS lignes FROM lake.silver.voitures").show()
spark.sql("""SELECT snapshot_id, operation,
                    summary['added-records'] AS ajoutees, summary['deleted-records'] AS supprimees
             FROM lake.silver.voitures.snapshots ORDER BY committed_at DESC LIMIT 1""").show(truncate=False)

spark.stop()
