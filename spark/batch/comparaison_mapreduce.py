"""Meme calcul que le MapReduce : temperature moyenne par departement et par annee."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("comparaison_mapreduce").getOrCreate()

df = (spark.read.option("sep", "\t")
      .csv("hdfs://namenode:8020/datalake/mapreduce/entree")
      .toDF("departement", "annee", "temperature"))

res = (df.groupBy("departement", "annee")
         .agg(F.round(F.avg(F.col("temperature").cast("double")), 2).alias("temp_moyenne"))
         .orderBy("departement", "annee"))

res.show(4)
print("lignes en sortie :", res.count())
