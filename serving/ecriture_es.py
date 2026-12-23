"""Écriture d'un DataFrame dans Elasticsearch.

En local : connecteur elasticsearch-spark. Sur la plateforme partagée (ES_BULK=1) : API _bulk,
car le connecteur n'y est pas annoncé. Seuls de petits lots d'agrégats passent par ici.
"""
import json
import os
import urllib.request

from index_es import URL, entetes, nom_index


def _bulk(df, index, identifiant):
    lignes = []
    for texte in df.toJSON().collect():
        cle = json.loads(texte)[identifiant]
        lignes.append(json.dumps({"index": {"_index": index, "_id": cle}}))
        lignes.append(texte)
    if not lignes:
        return
    entete = dict(entetes(), **{"Content-Type": "application/x-ndjson"})
    req = urllib.request.Request(URL + "/_bulk", method="POST", headers=entete,
                                 data=("\n".join(lignes) + "\n").encode("utf-8"))
    with urllib.request.urlopen(req, timeout=60) as r:
        if json.load(r).get("errors"):
            raise RuntimeError("Elasticsearch a refusé des documents de l'index " + index)


def ecrire(df, index, identifiant="doc_id"):
    """Le même identifiant remplace le document : rejouer un lot ne crée pas de doublon."""
    index = nom_index(index)
    if os.getenv("ES_BULK") == "1":
        _bulk(df, index, identifiant)
        return
    (df.write.format("org.elasticsearch.spark.sql")
     .option("es.nodes", "elasticsearch").option("es.port", "9200")
     .option("es.nodes.wan.only", "true")
     .option("es.net.http.auth.user", "elastic")
     .option("es.net.http.auth.pass", os.environ["ELASTIC_PASSWORD"])
     .option("es.mapping.id", identifiant)
     .mode("append").save(index))
