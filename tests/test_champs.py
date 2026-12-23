"""Tests hors ligne de construire_message. Les exemples sont fabriqués à la main :
aucune réponse réelle de l'API, aucune adresse réelle."""
import json
from pathlib import Path

from jsonschema.validators import validator_for

from producer.champs import construire_message

SCHEMA = json.loads((Path(__file__).resolve().parents[1] / "docs" / "schema_message_tx.json").read_text(encoding="utf-8"))
VALIDATEUR = validator_for(SCHEMA)(SCHEMA)
HEURE = "2026-12-23T10:00:00Z"
TX = "a1" * 32
PARENT_1, PARENT_2 = "b2" * 32, "c3" * 32
ADR = [f"bc1qfictif{i:032d}" for i in range(4)]


def tx_type():
    return {
        "txid": TX, "fee": 1500, "size": 400, "weight": 1000,
        "vin": [
            {"txid": PARENT_1, "vout": 0, "is_coinbase": False,
             "prevout": {"value": 50_000, "scriptpubkey_address": ADR[0]}},
            {"txid": PARENT_2, "vout": 1, "is_coinbase": False,
             "prevout": {"value": 30_000, "scriptpubkey_address": ADR[1]}},
        ],
        "vout": [
            {"value": 70_000, "scriptpubkey_address": ADR[2]},
            {"value": 8_500, "scriptpubkey_address": ADR[3]},
        ],
    }


def test_message_conforme_au_schema():
    m = construire_message(tx_type(), HEURE)
    assert list(VALIDATEUR.iter_errors(m)) == []
    assert (m["n_inputs"], m["n_outputs"]) == (2, 2)
    assert m["total_in_value"] == 80_000 and m["total_out_value"] == 78_500
    assert (m["n_in_addresses"], m["n_out_addresses"]) == (2, 2)
    assert m["is_coinbase"] is False


def test_aucune_adresse_dans_le_message():
    texte = json.dumps(construire_message(tx_type(), HEURE))
    assert "bc1" not in texte and "scriptpubkey" not in texte
    assert not any(adresse in texte for adresse in ADR)


def test_parents_sans_doublon_et_dans_l_ordre():
    tx = tx_type()
    tx["vin"].append({"txid": PARENT_1, "vout": 1, "is_coinbase": False,
                      "prevout": {"value": 1, "scriptpubkey_address": ADR[0]}})
    assert construire_message(tx, HEURE)["parents"] == [PARENT_1, PARENT_2]


def test_sortie_sans_adresse_n_est_pas_comptee():
    tx = tx_type()
    tx["vout"].append({"value": 0})                       # type OP_RETURN : pas d'adresse
    m = construire_message(tx, HEURE)
    assert m["n_outputs"] == 3 and m["n_out_addresses"] == 2


def test_coinbase_sans_parents_ni_total_en_entree():
    tx = {"txid": TX, "fee": 0, "size": 200, "weight": 800,
          "vin": [{"txid": "0" * 64, "vout": 4294967295, "is_coinbase": True, "prevout": None}],
          "vout": [{"value": 625_000_000, "scriptpubkey_address": ADR[2]}]}
    m = construire_message(tx, HEURE)
    assert m["is_coinbase"] is True
    assert "parents" not in m and "total_in_value" not in m
    assert list(VALIDATEUR.iter_errors(m)) == []


def test_entree_sans_prevout_omet_les_champs_optionnels():
    tx = tx_type()
    del tx["vin"][0]["prevout"]
    m = construire_message(tx, HEURE)
    assert "total_in_value" not in m and "n_in_addresses" not in m
    assert list(VALIDATEUR.iter_errors(m)) == []
