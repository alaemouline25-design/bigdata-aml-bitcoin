"""Tests de construire_message sur une vraie transaction enregistrée (sans réseau)."""
import json
from pathlib import Path

from producer.champs import construire_message

TX = json.loads((Path(__file__).parent / "data" / "tx_exemple.json").read_text())


def test_champs_sur_transaction_reelle():
    m = construire_message(TX)
    assert m["fee"] == 1045
    assert m["n_inputs"] == 2 and m["n_outputs"] == 2
    assert m["is_coinbase"] is False
    # les frais valent ce que les entrées apportent moins ce que les sorties reçoivent
    assert m["total_in_value"] - m["total_out_value"] == m["fee"]
    assert len(m["parents"]) == 2


def test_aucune_adresse_en_clair():
    texte = json.dumps(construire_message(TX))
    for v in TX["vin"]:
        assert v["prevout"]["scriptpubkey_address"] not in texte
    for o in TX["vout"]:
        assert o["scriptpubkey_address"] not in texte


def test_un_seul_parent_si_deux_entrees_viennent_de_la_meme_transaction():
    tx = json.loads(json.dumps(TX))             # copie, pour ne pas modifier TX
    tx["vin"][1]["txid"] = tx["vin"][0]["txid"]
    m = construire_message(tx)
    assert m["n_inputs"] == 2                   # toujours 2 entrées...
    assert len(m["parents"]) == 1               # ...mais un seul parent