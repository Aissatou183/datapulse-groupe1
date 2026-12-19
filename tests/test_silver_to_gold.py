"""Tests unitaires de silver_to_gold : dimensions et table de faits (fonctions pures).

Le MERGE (relance sans doublon) a besoin d'un catalogue Iceberg : il se vérifie en lançant
le job deux fois sur la même date et en comparant les comptes (voir sql/demo_iceberg.sql).
"""
from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import silver_to_gold as g

SCHEMA_SILVER = ("departement STRING, heure TIMESTAMP, annee INT, temperature_2m DOUBLE, "
                 "relative_humidity_2m DOUBLE, precipitation DOUBLE, "
                 "soil_moisture_0_to_7cm DOUBLE, et0_fao_evapotranspiration DOUBLE, "
                 "date_ingestion DATE")
SCHEMA_REF = "region STRING, departement STRING, latitude DOUBLE, longitude DOUBLE"

REFERENTIEL = [
    ("Dakar", "Dakar", 14.7, -17.4),
    ("Dakar", "Pikine", 14.75, -17.4),
    ("Thiès", "Thiès", 14.8, -16.9),
]


@pytest.fixture(scope="module")
def spark():
    # Pas de spark.stop() : la session peut être partagée avec les autres fichiers de tests.
    return (SparkSession.builder.master("local[1]").appName("tests_silver_to_gold")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate())


def ligne(departement, heure, temperature=30.0):
    return (departement, heure, heure.year, temperature, 50.0, 0.0, 0.1, 0.2,
            date(2026, 12, 17))


def silver(spark, lignes):
    # Heures passees en texte puis converties par Spark (session en UTC) : le resultat ne depend
    # pas du fuseau de la machine qui lance les tests.
    brut = [(lg[0], lg[1].strftime("%Y-%m-%d %H:%M:%S")) + tuple(lg[2:]) for lg in lignes]
    schema = SCHEMA_SILVER.replace("heure TIMESTAMP", "heure STRING")
    df = spark.createDataFrame(brut, schema)
    return df.withColumn("heure", F.col("heure").cast("timestamp"))


def referentiel(spark):
    return spark.createDataFrame(REFERENTIEL, SCHEMA_REF)


# --- dim_temps -------------------------------------------------------------------------------

def test_dim_temps_hivernage_de_juin_a_octobre(spark):
    attendu = {
        datetime(2025, 5, 31, 23): "saison_seche",
        datetime(2025, 6, 1, 0): "hivernage",
        datetime(2025, 10, 31, 23): "hivernage",
        datetime(2025, 11, 1, 0): "saison_seche",
    }
    df = silver(spark, [ligne("Dakar", h) for h in attendu])
    dim = g.build_dim_temps(df).withColumn("h", F.date_format("heure", "yyyy-MM-dd HH:mm:ss"))
    obtenu = {r["h"]: r["saison"] for r in dim.collect()}
    assert obtenu == {h.strftime("%Y-%m-%d %H:%M:%S"): s for h, s in attendu.items()}


def test_dim_temps_une_ligne_par_heure_distincte(spark):
    h1, h2 = datetime(2025, 7, 1, 10), datetime(2025, 7, 1, 11)
    lignes = [ligne(d, h) for d in ("Dakar", "Pikine", "Thiès") for h in (h1, h2)]
    dim = g.build_dim_temps(silver(spark, lignes))
    assert dim.count() == 2


def test_dim_temps_attributs_calendaires(spark):
    dim = g.build_dim_temps(silver(spark, [ligne("Dakar", datetime(2025, 7, 14, 15))]))
    r = dim.collect()[0]
    assert (r["annee"], r["mois"], r["jour"], r["heure_du_jour"]) == (2025, 7, 14, 15)
    assert str(r["date"]) == "2025-07-14"


# --- dim_region et dim_departement -------------------------------------------------------------

def test_dim_region_une_ligne_par_region_cle_alphabetique(spark):
    dim = g.build_dim_region(referentiel(spark)).orderBy("id_region").collect()
    assert [(r["id_region"], r["nom_region"]) for r in dim] == [(1, "Dakar"), (2, "Thiès")]


def test_dim_departement_rattache_a_sa_region(spark):
    ref = referentiel(spark)
    dim = g.build_dim_departement(ref, g.build_dim_region(ref)).collect()
    par_nom = {r["nom_departement"]: r for r in dim}
    assert len(dim) == 3
    assert len({r["id_departement"] for r in dim}) == 3          # clés uniques
    assert par_nom["Dakar"]["id_region"] == par_nom["Pikine"]["id_region"] == 1
    assert par_nom["Thiès"]["id_region"] == 2


# --- fait_meteo_horaire ------------------------------------------------------------------------

def _dim_departement(spark):
    ref = referentiel(spark)
    return g.build_dim_departement(ref, g.build_dim_region(ref))


def test_fait_ecarte_un_departement_inconnu(spark):
    h = datetime(2025, 7, 1, 10)
    df = silver(spark, [ligne("Dakar", h), ligne("Pikine", h), ligne("Inconnu", h)])
    faits = g.build_fait_meteo(df, _dim_departement(spark))
    ids_connus = {r["id_departement"] for r in _dim_departement(spark).collect()}
    assert faits.count() == 2
    assert {r["id_departement"] for r in faits.collect()} <= ids_connus


def test_fait_une_ligne_par_departement_et_heure(spark):
    heures = [datetime(2025, 7, 1, 10), datetime(2025, 7, 1, 11)]
    lignes = [ligne(d, h, temperature=float(i)) for i, d in enumerate(("Dakar", "Pikine"))
              for h in heures]
    faits = g.build_fait_meteo(silver(spark, lignes), _dim_departement(spark))
    cles = {(r["id_departement"], r["heure"]) for r in faits.collect()}
    assert faits.count() == 4 and len(cles) == 4


def test_fait_garde_les_mesures(spark):
    h = datetime(2025, 7, 1, 10)
    faits = g.build_fait_meteo(silver(spark, [ligne("Dakar", h, temperature=37.5)]),
                               _dim_departement(spark))
    r = faits.collect()[0]
    assert r["temperature_2m"] == 37.5 and r["annee"] == 2025


# --- quarantaine gold --------------------------------------------------------------------------

def test_rejets_departement_inconnu_avec_motif(spark):
    h = datetime(2025, 7, 1, 10)
    df = silver(spark, [ligne("Dakar", h), ligne("Inconnu", h)])
    rejets = g.build_rejets_gold(df, _dim_departement(spark)).collect()
    assert len(rejets) == 1
    assert rejets[0]["departement"] == "Inconnu"
    assert rejets[0]["motif_rejet"] == "departement_inconnu"
    assert rejets[0]["date_ingestion"] == date(2026, 12, 17)
    assert rejets[0]["date_rejet"] is not None


def test_faits_plus_rejets_egalent_silver(spark):
    """Aucune ligne de silver ne disparaît sans trace."""
    h = datetime(2025, 7, 1, 10)
    df = silver(spark, [ligne("Dakar", h), ligne("Pikine", h),
                        ligne("Inconnu", h), ligne("Autre", h)])
    dim = _dim_departement(spark)
    assert g.build_fait_meteo(df, dim).count() + g.build_rejets_gold(df, dim).count() == df.count()


def test_aucun_rejet_si_tous_les_departements_sont_connus(spark):
    h = datetime(2025, 7, 1, 10)
    df = silver(spark, [ligne("Dakar", h), ligne("Thiès", h)])
    assert g.build_rejets_gold(df, _dim_departement(spark)).count() == 0
