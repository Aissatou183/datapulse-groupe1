"""Point d'entrée du producteur sur la plateforme partagée (service producer-gN)."""
import os
import sys
from pathlib import Path

ICI = Path(__file__).resolve().parent
os.environ.setdefault("KAFKA_SERVEURS", os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
os.environ.setdefault("CSV_DEPARTEMENTS", str(ICI / "era5" / "departements.csv"))
if not os.getenv("KAFKA_TOPIC"):
    os.environ["KAFKA_TOPIC"] = os.environ["GROUPE"] + ".events"   # jamais hors de notre espace
sys.path.insert(0, str(ICI / "producteur"))

import producteur  # noqa: E402

if __name__ == "__main__":
    producteur.main()
