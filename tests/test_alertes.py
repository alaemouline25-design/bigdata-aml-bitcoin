"""Tests hors ligne de J4 : règle du direct, évaluation, contenu d'une alerte."""
from datetime import datetime, timezone

import pandas as pd

from streaming.alertes import operation
from streaming.evaluer_alertes import mesurer
from streaming.scoring import scorer_direct

NORMALE = {"txid": "a" * 64, "fee": 1000, "weight": 900, "n_inputs": 1, "n_outputs": 2,
           "is_coinbase": False, "total_out_value": 50_000}


def test_transaction_ordinaire_sans_alerte():
    r = scorer_direct(pd.DataFrame([NORMALE])).iloc[0]
    assert r["motifs"] == [] and r["score"] < r["seuil"]


def test_deux_motifs_donnent_une_alerte():
    tx = {**NORMALE, "n_inputs": 40, "n_outputs": 30}
    r = scorer_direct(pd.DataFrame([tx])).iloc[0]
    assert r["motifs"] == ["beaucoup_entrees", "beaucoup_sorties"] and r["score"] >= r["seuil"]


def test_coinbase_jamais_en_alerte():
    tx = {**NORMALE, "is_coinbase": True, "n_outputs": 500, "total_out_value": 10**10}
    assert scorer_direct(pd.DataFrame([tx])).iloc[0]["score"] == 0


def test_volume_absent_accepte():
    r = scorer_direct(pd.DataFrame([{**NORMALE, "total_out_value": None}, NORMALE]))
    assert list(r["score"]) == [0, 0]


def test_alerte_en_upsert_sans_etiquette_ni_adresse():
    tx = {"txid": "123", "source": "replay", "event_time": pd.Timestamp("2026-12-24 10:00:00"),
          "time_step": 35, "score": 0.8, "seuil": 0.25, "methode": "foret_aleatoire", "motifs": []}
    op = operation(tx, datetime(2026, 12, 24, 10, 0, 4, tzinfo=timezone.utc))
    assert op._filter == {"_id": "123"} and op._upsert
    assert set(op._doc["$set"]) == {"source", "score", "seuil", "methode", "motifs", "time_step"}
    assert op._doc["$setOnInsert"]["latence_s"] == 4


def test_precision_et_rappel():
    etiquettes = pd.DataFrame({"txid": ["1", "2", "3", "4"], "label": [1, 1, 0, 0]})
    m = mesurer({"1", "3", "99"}, etiquettes)
    assert (m["vp"], m["fp"], m["fn"]) == (1, 1, 1)
    assert m["precision"] == m["rappel"] == 0.5
