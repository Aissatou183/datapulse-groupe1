"""Point d'entrée du streaming sur la plateforme partagée (service streaming-gN).

Tous les noms sont dérivés de GROUPE : sans cette variable, le job s'arrête plutôt
que d'écrire hors de l'espace du groupe.
"""
import os
import sys
import time
from pathlib import Path

RACINE = Path(__file__).resolve().parents[2]
G = os.environ["GROUPE"]
defauts = {
    "TZ": "UTC",
    "KAFKA_BOOTSTRAP": "kafka:9092",
    "KAFKA_TOPIC": os.getenv("KAFKA_TOPIC_PREFIX", G + ".") + "events",
    "ICEBERG_NAMESPACE_PREFIX": G + "_",
    "ELASTICSEARCH_URL": "http://elasticsearch:9200",
    "ES_INDEX_PREFIX": G + "-",
    "ES_BULK": "1",
    "CSV_DEPARTEMENTS": str(RACINE / "ingestion" / "era5" / "departements.csv"),
    "STREAMING_CHECKPOINT_DIR": os.getenv(
        "CHECKPOINT_DIR", "hdfs://namenode:8020/datalake/%s/_checkpoints" % G) + "/streaming",
}
for cle, valeur in defauts.items():
    os.environ.setdefault(cle, valeur)
time.tzset()
sys.path[:0] = [str(RACINE / "spark" / "streaming"), str(RACINE / "serving")]

import streaming  # noqa: E402

if __name__ == "__main__":
    streaming.main()
