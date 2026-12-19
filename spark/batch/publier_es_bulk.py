"""Publie une table gold du batch dans Elasticsearch par l'API HTTP _bulk (sans connecteur Spark).

Usage : publier_es_bulk.py <date> <table> <index> <colonne_cle> [<colonne_cle> ...]

- <date> n'est utilisee que pour la trace (meme signature que les autres jobs batch).
- Le document a pour _id la concatenation des colonnes cles separees par « | » : rejouer le
  chargement remplace le document au lieu d'en creer un second (idempotent).
- Le mot de passe est lu dans la variable d'environnement ELASTIC_PASSWORD (jamais dans le depot).
- Convient aux petites tables (quelques milliers de lignes) : les lignes sont lues en flux
  puis envoyees par lots.
"""
import base64
import datetime
import decimal
import json
import os
import sys
import urllib.error
import urllib.request

URL = os.getenv("ES_URL", "http://elasticsearch:9200")
TAILLE_LOT = 1000


def convertir(valeur):
    """Rend une valeur Spark serialisable en JSON (dates en ISO 8601, decimaux en float)."""
    if isinstance(valeur, (datetime.datetime, datetime.date)):
        return valeur.isoformat()
    if isinstance(valeur, decimal.Decimal):
        return float(valeur)
    return valeur


def construire_document(ligne: dict, cles: list) -> tuple:
    """Retourne (doc_id, document) pour une ligne ; doc_id = cles jointes par « | »."""
    doc_id = "|".join(str(ligne[c]) for c in cles)
    document = {k: convertir(v) for k, v in ligne.items()}
    document["doc_id"] = doc_id
    return doc_id, document


def corps_bulk(index: str, documents) -> bytes:
    """Corps NDJSON de l'API _bulk : une action « index » (avec _id) puis le document."""
    lignes = []
    for doc_id, document in documents:
        lignes.append(json.dumps({"index": {"_index": index, "_id": doc_id}}))
        lignes.append(json.dumps(document, ensure_ascii=False))
    return ("\n".join(lignes) + "\n").encode("utf-8")


def envoyer_lot(index: str, documents, url: str = URL) -> int:
    """Envoie un lot ; leve une erreur si Elasticsearch en rejette un document."""
    jeton = base64.b64encode(("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()).decode()
    requete = urllib.request.Request(
        url + "/_bulk", method="POST", data=corps_bulk(index, documents),
        headers={"Authorization": "Basic " + jeton, "Content-Type": "application/x-ndjson"})
    with urllib.request.urlopen(requete, timeout=60) as reponse:
        resultat = json.loads(reponse.read())
    if resultat.get("errors"):
        # on n'affiche que le premier motif d'erreur, jamais d'identifiant
        premier = next(i["index"]["error"] for i in resultat["items"] if "error" in i["index"])
        raise RuntimeError("Elasticsearch a rejete des documents : %s" % premier)
    return len(resultat["items"])


def publier(lignes, index: str, cles: list, url: str = URL) -> int:
    """Publie un iterable de dictionnaires par lots ; retourne le nombre de documents."""
    total, lot = 0, []
    for ligne in lignes:
        lot.append(construire_document(ligne, cles))
        if len(lot) >= TAILLE_LOT:
            total += envoyer_lot(index, lot, url)
            lot = []
    if lot:
        total += envoyer_lot(index, lot, url)
    return total


if __name__ == "__main__":
    if len(sys.argv) < 5:
        sys.exit(__doc__)
    date, table, index, cles = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("publier_es_bulk").getOrCreate()
        lignes = (r.asDict() for r in spark.table(table).toLocalIterator())
        n = publier(lignes, index, cles)
        print("%d documents publies dans %s (%s)" % (n, index, date))
        spark.stop()
    except Exception as erreur:
        print("ERREUR publier_es_bulk (%s) : %s" % (index, erreur), file=sys.stderr)
        sys.exit(1)  # Airflow voit la tache en echec
