"""Configuration pytest : rend le module ingestion/era5/telecharger importable."""
import sys
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RACINE / "ingestion" / "era5"))