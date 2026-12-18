"""Tests unitaires des fonctions bronze -> silver (PySpark, sans HDFS ni réseau)."""
import os
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark", "batch"))

from bronze_to_silver import (  # noqa: E402
    ajouter_motif_rejet,
    cast_types,
    corriger_humidite_sol,
    dedoublonner,
)


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]")
               .appName("tests-bronze-silver")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false")
               # Comme Spark 3.5 (image Docker du projet) : une valeur illisible
               # donne null au lieu d'une erreur. Spark 4 active ANSI par défaut.
               .config("spark.sql.ansi.enabled", "false")
               .getOrCreate())
    yield session
    session.stop()


def _ligne_valide(**changements):
    ligne = {
        "departement": "Dakar",
        "heure_iso": "2024-01-01T00:00",
        "date_ingestion": "2026-12-15",
        "temperature_2m": 25.0,
        "relative_humidity_2m": 60.0,
        "precipitation": 0.0,
        "soil_moisture_0_to_7cm": 0.2,
        "et0_fao_evapotranspiration": 0.1,
    }
    ligne.update(changements)
    return ligne


SCHEMA = StructType(
    [StructField(c, StringType(), True)
     for c in ("departement", "heure_iso", "date_ingestion")]
    + [StructField(c, DoubleType(), True)
       for c in ("temperature_2m", "relative_humidity_2m", "precipitation",
                 "soil_moisture_0_to_7cm", "et0_fao_evapotranspiration")])


def _df(spark, lignes):
    # Schéma explicite : Spark ne peut pas deviner le type d'une colonne
    # qui ne contient que None (cas "valeur manquante").
    colonnes = [f.name for f in SCHEMA.fields]
    return spark.createDataFrame(
        [tuple(l[c] for c in colonnes) for l in lignes], SCHEMA)


def test_cast_types_convertit_heure_et_date(spark):
    df = cast_types(_df(spark, [_ligne_valide()]))
    ligne = df.collect()[0]
    assert ligne["heure"].year == 2024 and ligne["heure"].hour == 0
    assert str(ligne["date_ingestion"]) == "2026-12-15"


def test_cast_types_heure_illisible_donne_null(spark):
    df = cast_types(_df(spark, [_ligne_valide(heure_iso="pas-une-heure")]))
    assert df.collect()[0]["heure"] is None


def test_corriger_humidite_sol(spark):
    lignes = [_ligne_valide(soil_moisture_0_to_7cm=v)
              for v in (-0.005, -0.5, 0.3)]
    valeurs = [r["soil_moisture_0_to_7cm"]
               for r in corriger_humidite_sol(_df(spark, lignes)).collect()]
    assert valeurs == [0.0, -0.5, 0.3]


@pytest.mark.parametrize("changement, motif", [
    ({}, None),
    ({"temperature_2m": 70.0}, "temperature_hors_plage"),
    ({"relative_humidity_2m": 120.0}, "humidite_hors_plage"),
    ({"precipitation": -1.0}, "pluie_negative"),
    ({"soil_moisture_0_to_7cm": 1.5}, "humidite_sol_hors_plage"),
    ({"et0_fao_evapotranspiration": -0.2}, "et0_negative"),
    ({"temperature_2m": None}, "valeur_manquante"),
])
def test_motif_rejet(spark, changement, motif):
    df = cast_types(_df(spark, [_ligne_valide(**changement)]))
    resultat = ajouter_motif_rejet(df).collect()[0]
    assert resultat["motif_rejet"] == motif  # vérifier le nom de la colonne


def test_motif_rejet_heure_invalide(spark):
    df = cast_types(_df(spark, [_ligne_valide(heure_iso="xx")]))
    assert ajouter_motif_rejet(df).collect()[0]["motif_rejet"] == "heure_invalide"


def test_dedoublonner_garde_une_ligne_par_departement_et_heure(spark):
    df = _df(spark, [_ligne_valide(), _ligne_valide(),
                     _ligne_valide(departement="Thies")])
    assert dedoublonner(df).count() == 2


def test_dedoublonner_garde_la_plus_recente(spark):
    # À activer une fois le dédoublonnage corrigé (row_number sur date_ingestion).
    df = _df(spark, [
        _ligne_valide(date_ingestion="2026-12-01", temperature_2m=20.0),
        _ligne_valide(date_ingestion="2026-12-15", temperature_2m=30.0),
    ])
    assert dedoublonner(df).collect()[0]["temperature_2m"] == 30.0
