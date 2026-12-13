"""Tests de la supervision du streaming, sans Elasticsearch ni Airflow."""
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))

import verif_streaming as v

MAINTENANT = datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc)


def il_y_a(minutes):
    return (MAINTENANT.timestamp() - minutes * 60) * 1000


def test_donnees_recentes():
    v.verifier(MAINTENANT, lire=lambda index, champ: il_y_a(5))


def test_donnees_perimees():
    with pytest.raises(RuntimeError, match="perime"):
        v.verifier(MAINTENANT, lire=lambda index, champ: il_y_a(120))


def test_index_vide():
    with pytest.raises(RuntimeError, match="vide"):
        v.verifier(MAINTENANT, lire=lambda index, champ: None)


def test_elasticsearch_arrete():
    def lire(index, champ):
        raise OSError("connexion refusee")

    with pytest.raises(RuntimeError, match="illisible"):
        v.verifier(MAINTENANT, lire=lire)


def test_pluie_ignoree_avant_juin():
    assert "datapulse-pluie-hivernage" not in v.index_a_verifier(datetime(2027, 1, 5))
    assert "datapulse-pluie-hivernage" in v.index_a_verifier(MAINTENANT)
