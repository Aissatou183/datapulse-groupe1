"""Tests de l'API REST (bonus) : Elasticsearch est remplace par des reponses simulees."""
import sys
from pathlib import Path

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
import app as api  # noqa: E402


@pytest.fixture
def client():
    api.app.config["TESTING"] = True
    return api.app.test_client()


def _simuler(monkeypatch, reponses):
    """Remplace es() : renvoie les reponses dans l'ordre (ou leve l'exception donnee)."""
    appels = []

    def faux_es(methode, chemin, corps=None):
        appels.append((methode, chemin, corps))
        reponse = reponses.pop(0)
        if isinstance(reponse, Exception):
            raise reponse
        return reponse

    monkeypatch.setattr(api, "es", faux_es)
    return appels


def _agregat(*sources):
    buckets = [{"derniere": {"hits": {"hits": [{"_source": s}]}}} for s in sources]
    return {"aggregations": {"regions": {"buckets": buckets}}}


def test_health_ok(client, monkeypatch):
    _simuler(monkeypatch, [{"status": "green"}])
    reponse = client.get("/api/health")
    assert reponse.status_code == 200
    assert reponse.get_json() == {"api": "ok", "elasticsearch": "green"}


def test_health_503_si_elasticsearch_est_arrete(client, monkeypatch):
    _simuler(monkeypatch, [requests.ConnectionError("arrete")])
    reponse = client.get("/api/health")
    assert reponse.status_code == 503
    assert reponse.get_json()["elasticsearch"] == "indisponible"


def test_temperature_prevue_regions_triees(client, monkeypatch):
    appels = _simuler(monkeypatch, [_agregat(
        {"region": "Thies", "temperature_max": 34.5}, {"region": "Dakar", "temperature_max": 29.1})])
    donnees = client.get("/api/indicateurs/temperature-prevue").get_json()
    assert [r["region"] for r in donnees["regions"]] == ["Dakar", "Thies"]
    assert appels[0][1] == "/datapulse-temperature-1h/_search"


def test_parcelles_en_alerte_filtre_sur_la_derniere_fenetre(client, monkeypatch):
    appels = _simuler(monkeypatch, [
        {"hits": {"hits": [{"_source": {"debut": "2026-12-20T12:00:00Z", "fin": "2026-12-20T12:15:00Z"}}]}},
        {"hits": {"total": {"value": 2}, "hits": [
            {"_source": {"id_parcelle": "P001", "region": "Kaolack", "humidite_moyenne": 0.08}},
            {"_source": {"id_parcelle": "P002", "region": "Kaolack", "humidite_moyenne": 0.10}}]}}])
    donnees = client.get("/api/indicateurs/parcelles-en-alerte").get_json()
    assert donnees["nb_parcelles_en_alerte"] == 2
    assert donnees["parcelles"][0]["id_parcelle"] == "P001"
    filtres = appels[1][2]["query"]["bool"]["filter"]
    assert {"term": {"debut": "2026-12-20T12:00:00Z"}} in filtres
    assert {"term": {"alerte_stress": True}} in filtres


def test_parcelles_en_alerte_index_vide(client, monkeypatch):
    _simuler(monkeypatch, [{"hits": {"hits": []}}])
    donnees = client.get("/api/indicateurs/parcelles-en-alerte").get_json()
    assert donnees["nb_parcelles_en_alerte"] == 0
    assert donnees["parcelles"] == []


def test_pluie_hivernage_et_erreur_elasticsearch(client, monkeypatch):
    _simuler(monkeypatch, [_agregat({"region": "Ziguinchor", "situation": "en_avance", "ecart_pct": 12.5})])
    donnees = client.get("/api/indicateurs/pluie-hivernage").get_json()
    assert donnees["regions"][0]["situation"] == "en_avance"
    _simuler(monkeypatch, [requests.Timeout("lent")])
    assert client.get("/api/indicateurs/pluie-hivernage").status_code == 503
