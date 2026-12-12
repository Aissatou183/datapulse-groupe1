"""Écriture d'un DataFrame dans Elasticsearch (connecteur elasticsearch-spark)."""
import os


def ecrire(df, index, identifiant="doc_id"):
    """Le même identifiant remplace le document : rejouer un lot ne crée pas de doublon."""
    (df.write.format("org.elasticsearch.spark.sql")
     .option("es.nodes", "elasticsearch").option("es.port", "9200")
     .option("es.nodes.wan.only", "true")
     .option("es.net.http.auth.user", "elastic")
     .option("es.net.http.auth.pass", os.environ["ELASTIC_PASSWORD"])
     .option("es.mapping.id", identifiant)
     .mode("append").save(index))
