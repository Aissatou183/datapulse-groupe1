"""Tests de la partie temps réel : pytest tests/test_streaming.py (PySpark et Java requis pour Spark)."""
import json
import os
import random
import shutil
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

racine = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(racine / "spark" / "streaming"), str(racine / "ingestion" / "producteur"),
                str(racine / "serving")]

import calculs
import previsions
import simulation


def test_parcelles_et_bornes():
    parcelles = simulation.creer_parcelles()
    assert len(parcelles) == 300 and len({p.region for p in parcelles}) == 14
    p, alea = parcelles[0], random.Random(1)
    avant = p.humidite
    simulation.avancer(p, 3600, 0, 24, False, alea)
    assert p.humidite < avant
    simulation.avancer(p, 3600, 50, 24, False, alea)
    assert p.humidite == simulation.CAPACITE_CHAMP


def test_messages_par_region():
    deps = previsions.lire_departements(racine / "ingestion" / "era5" / "departements.csv")
    rep = {"hourly": {"time": ["2026-07-10T12:00"], "temperature_2m": [30.0], "precipitation": [1.0]},
           "daily": {"time": ["2026-07-09", "2026-07-10"], "precipitation_sum": [4.0, 9.0]}}
    msgs = previsions.messages_par_region(deps, [rep] * 46,
                                          datetime(2026, 7, 10, 12, 5, tzinfo=timezone.utc))
    assert len(msgs) == 14
    assert msgs[0]["temperature_prevue"] == 30.0
    assert msgs[0]["pluie_passee"] == {"2026-07-09": 4.0}  # le jour en cours est exclu


def test_comparaison_pluie():
    histo = {2024: {"06-01": 10, "06-02": 10, "06-03": 10},
             2025: {"06-01": 20, "06-02": 0, "06-03": 0},
             2026: {"06-01": 40}}
    r = calculs.comparer_pluie(histo, 2026, {"2026-06-02": 5, "2026-06-03": 5}, date(2026, 6, 3))
    assert (r["cumul_mm"], r["moyenne_mm"], r["situation"], r["complet"]) == (50, 25, "en_avance", True)
    assert calculs.comparer_pluie(histo, 2026, {}, date(2026, 6, 3))["complet"] is False
    assert calculs.comparer_pluie(histo, 2026, {}, date(2026, 5, 31)) is None


def test_saison_terminee():
    assert calculs.date_limite(date(2026, 12, 11)) == date(2026, 10, 31)


@pytest.fixture(scope="module")
def spark():
    # Hors CI, les tests Spark sont sautes (avec la raison) si Java manque.
    if not (os.getenv("CI") or os.getenv("JAVA_HOME") or shutil.which("java")):
        pytest.skip("Java absent : voir le README pour lancer les tests Spark avec Docker")
    pyspark = pytest.importorskip("pyspark.sql")
    s = (pyspark.SparkSession.builder.master("local[1]")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


def _kafka(spark, messages):
    return spark.createDataFrame([(json.dumps(m),) for m in messages], "value STRING")


def test_alerte_stress(spark):
    import transformations as T
    base = {"code_region": "TH", "region": "Thiès", "horodatage": "2026-12-11T10:01:00.000000Z"}
    msgs = [dict(base, id_parcelle="P001", humidite_sol=0.10),
            dict(base, id_parcelle="P002", humidite_sol=0.13),
            dict(base, id_parcelle="P003", humidite_sol=9.0)]  # invalide
    capteurs = T.lire_capteurs(_kafka(spark, msgs))
    r = {l["id_parcelle"]: l for l in T.humidite_parcelle(capteurs).collect()}
    assert set(r) == {"P001", "P002"}
    assert r["P001"]["alerte_stress"] and not r["P002"]["alerte_stress"]
    assert r["P001"]["doc_id"] == "P001|2026-12-11T10:00"
    assert T.humidite_region(capteurs).first()["nb_mesures"] == 2


def test_temperature_max(spark):
    import transformations as T
    base = {"code_region": "MT", "region": "Matam", "heure_prevue": "2026-12-11T10:00:00Z"}
    msgs = [dict(base, collecte="2026-12-11T10:00:00Z", temperature_prevue=31.0),
            dict(base, collecte="2026-12-11T10:15:00Z", temperature_prevue=33.5)]
    r = T.temperature_max(T.lire_previsions(_kafka(spark, msgs))).collect()
    assert len(r) == 1 and r[0]["temperature_max"] == 33.5


def test_tampon_gold(spark, monkeypatch):
    streaming = pytest.importorskip("streaming")
    fusions = []
    monkeypatch.setattr(streaming, "fusionner", lambda df, table, cles: fusions.append(df.collect()))
    table = "lake.gold.humidite_region_15min"
    tampon = streaming.TamponGold(table, periode=3600)

    lot = lambda n: spark.createDataFrame(
        [(datetime(2026, 12, 11, 10), datetime(2026, 12, 11, 10, 15), "TH", "Thiès", 0.1, n,
          "TH|2026-12-11T10:00")],
        "debut TIMESTAMP, fin TIMESTAMP, code_region STRING, region STRING, "
        "humidite_moyenne DOUBLE, nb_mesures BIGINT, doc_id STRING")
    tampon.ajouter(lot(1))
    tampon.ajouter(lot(5))
    assert fusions == []                       # période pas écoulée : rien n'est écrit
    tampon.periode = 0
    tampon.ajouter(lot(9))
    assert len(fusions) == 1 and len(fusions[0]) == 1 and fusions[0][0]["nb_mesures"] == 9
