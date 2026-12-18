"""Configuration pytest : rend importables les modules testés (ingestion et jobs Spark batch)."""
import os
import sys
from pathlib import Path

os.environ.setdefault("TZ", "UTC")  # les tests de dates ne dépendent pas du fuseau du poste

RACINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RACINE / "ingestion" / "era5"))
sys.path.insert(0, str(RACINE / "spark" / "batch"))
