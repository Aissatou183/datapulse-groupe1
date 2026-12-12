"""Tests unitaires de l'ingestion ERA5 (ingestion/era5/telecharger.py).

Aucun appel reseau : l'API Open-Meteo et WebHDFS sont simules.
"""
import io
import urllib.error

import pytest

import telecharger

LIGNES = [
    {"departement": "Dakar", "latitude": "14.7", "longitude": "-17.4"},
    {"departement": "Saint Louis", "latitude": "16.0", "longitude": "-16.5"},
    {"departement": "Kaolack", "latitude": "14.1", "longitude": "-16.1"},
]


class FausseReponse:
    """Imite la reponse de urllib.request.urlopen (gestionnaire de contexte)."""

    def __init__(self, contenu=b"{}"):
        self.contenu = contenu

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self.contenu


def erreur_http(code, message):
    return urllib.error.HTTPError("http://test", code, "erreur", {}, io.BytesIO(message.encode()))


def preparer_depot(monkeypatch, existants):
    """Simule HDFS et l'API ; retourne la liste des chemins ecrits."""
    ecrits = []
    monkeypatch.setattr(telecharger, "lire_departements", lambda: LIGNES)
    monkeypatch.setattr(telecharger, "hdfs_existe", lambda chemin: chemin in existants)
    monkeypatch.setattr(telecharger, "telecharger_json", lambda ligne, annee: b"{}")
    monkeypatch.setattr(telecharger, "hdfs_ecrire", lambda chemin, contenu: ecrits.append(chemin))
    monkeypatch.setattr(telecharger.time, "sleep", lambda s: None)
    return ecrits


def test_nom_fichier_remplace_les_espaces():
    assert telecharger.nom_fichier("Saint Louis", 2016) == "Saint_Louis_2016.json"


def test_dossier_bronze_est_date():
    assert telecharger.dossier_bronze("2026-12-10") == "/datalake/bronze/era5/date=2026-12-10"


def test_departements_csv_complet():
    lignes = telecharger.lire_departements()
    assert len(lignes) == 46
    assert len({l["departement"] for l in lignes}) == 46


def test_url_webhdfs_contient_l_operation_et_l_utilisateur():
    url = telecharger._url("/datalake/bronze/era5/x.json", "GETFILESTATUS")
    assert url.startswith("http://namenode:9870/webhdfs/v1/datalake/bronze/era5/x.json?")
    assert "op=GETFILESTATUS" in url
    assert "user.name=hadoop" in url


def test_quota_journalier_leve_une_exception(monkeypatch):
    def urlopen(url, timeout=None):
        raise erreur_http(429, '{"error":true,"reason":"Daily API request limit exceeded."}')

    monkeypatch.setattr(telecharger.urllib.request, "urlopen", urlopen)
    with pytest.raises(telecharger.QuotaJournalier):
        telecharger._appeler_api({"latitude": 14.7})


def test_erreur_client_leve_une_erreur_sans_nouvel_essai(monkeypatch):
    appels = []

    def urlopen(url, timeout=None):
        appels.append(url)
        raise erreur_http(400, "requete invalide")

    monkeypatch.setattr(telecharger.urllib.request, "urlopen", urlopen)
    with pytest.raises(RuntimeError, match="Erreur API 400"):
        telecharger._appeler_api({})
    assert len(appels) == 1


def test_erreur_serveur_est_retentee(monkeypatch):
    reponses = [erreur_http(500, "oups"), FausseReponse(b"donnees")]

    def urlopen(url, timeout=None):
        reponse = reponses.pop(0)
        if isinstance(reponse, Exception):
            raise reponse
        return reponse

    monkeypatch.setattr(telecharger.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(telecharger.time, "sleep", lambda s: None)
    assert telecharger._appeler_api({}) == b"donnees"
    assert reponses == []


def test_telecharger_json_borne_la_derniere_annee(monkeypatch):
    captures = []
    monkeypatch.setattr(telecharger, "_appeler_api", lambda params: captures.append(params) or b"{}")
    telecharger.telecharger_json(LIGNES[0], 2015)
    telecharger.telecharger_json(LIGNES[0], 2026)
    assert (captures[0]["start_date"], captures[0]["end_date"]) == ("2015-01-01", "2015-12-31")
    assert captures[1]["end_date"] == "2026-11-30"
    assert captures[0]["models"] == "era5"


def test_deposer_annee_ignore_les_fichiers_deja_presents(monkeypatch):
    dossier = telecharger.dossier_bronze("2026-12-10")
    existants = {f"{dossier}/{telecharger.nom_fichier(l['departement'], 2016)}" for l in LIGNES}
    ecrits = preparer_depot(monkeypatch, existants)
    assert telecharger.deposer_annee(2016, "2026-12-10") == 0
    assert ecrits == []


def test_deposer_annee_depose_seulement_les_manquants(monkeypatch):
    dossier = telecharger.dossier_bronze("2026-12-10")
    ecrits = preparer_depot(monkeypatch, {f"{dossier}/Kaolack_2016.json"})
    assert telecharger.deposer_annee(2016, "2026-12-10") == 2
    assert ecrits == [f"{dossier}/Dakar_2016.json", f"{dossier}/Saint_Louis_2016.json"]