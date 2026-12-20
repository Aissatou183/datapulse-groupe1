"""Meme calcul que le MapReduce : temperature moyenne par departement et par annee."""
from pyspark.sql import SparkSession, functions as F

ENTREE = "hdfs://namenode:8020/datalake/mapreduce/entree"
SORTIE = "hdfs://namenode:8020/datalake/mapreduce/sortie_spark"

spark = SparkSession.builder.appName("comparaison_spark").getOrCreate()
df = (spark.read.option("sep", "\t").csv(ENTREE)
      .toDF("departement", "annee", "temperature"))
res = (df.groupBy("departement", "annee")
         .agg(F.avg(F.col("temperature").cast("double")).alias("moy"))
         .select(F.concat_ws("|", "departement", "annee").alias("cle"),
                 F.format_string("%.2f", F.col("moy")).alias("temp_moyenne")))
res.coalesce(1).write.mode("overwrite").option("sep", "\t").csv(SORTIE)