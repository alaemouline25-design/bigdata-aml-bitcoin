"""Valide un fichier JSONL de messages (un message JSON par ligne) contre le contrat de messages.

Sert aux deux parties de J3, SANS Kafka :
  - la partie B (producteur direct) vérifie ce que son producteur écrit ;
  - la partie A (simulateur de rejeu et consommateur de contrôle) vérifie ce qu'elle reçoit.

Usage (depuis la racine du dépôt) :
    python producer/valider_jsonl.py data/sorties/live.jsonl
    python producer/valider_jsonl.py data/sorties/rejeu.jsonl --attendu 67504

Contrôles : conformité au schéma (docs/schema_message_tx.json), nombre de messages, txid distincts
(doublons), effectifs par source. Code de sortie 1 s'il y a un message non conforme, un doublon
ou un nombre de messages différent de --attendu.

Dépendance : pip install jsonschema
"""
import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from jsonschema import Draft7Validator

SCHEMA = Path(__file__).resolve().parent.parent / "docs" / "schema_message_tx.json"


def valider(chemin, attendu=None, max_erreurs_affichees=5):
    validateur = Draft7Validator(json.loads(SCHEMA.read_text(encoding="utf-8")))
    total = invalides = lignes_illisibles = 0
    sources, txids = Counter(), Counter()
    for numero, ligne in enumerate(Path(chemin).read_text(encoding="utf-8").splitlines(), start=1):
        if not ligne.strip():
            continue
        total += 1
        try:
            message = json.loads(ligne)
        except json.JSONDecodeError as e:
            lignes_illisibles += 1
            print(f"ligne {numero} : JSON illisible ({e})")
            continue
        erreurs = sorted(validateur.iter_errors(message), key=lambda e: list(e.path))
        if erreurs:
            invalides += 1
            if invalides <= max_erreurs_affichees:
                print(f"ligne {numero} : non conforme : {erreurs[0].message[:200]}")
        if isinstance(message, dict):
            sources[message.get("source")] += 1
            txids[message.get("txid")] += 1
    doublons = sum(n - 1 for n in txids.values() if n > 1)
    print(f"\nmessages lus        : {total}")
    print(f"non conformes       : {invalides + lignes_illisibles}")
    print(f"txid distincts      : {len(txids)} (doublons : {doublons})")
    print(f"par source          : {dict(sources)}")
    ok = invalides == 0 and lignes_illisibles == 0 and doublons == 0
    if attendu is not None:
        egal = total == attendu
        print(f"nombre attendu      : {attendu} -> {'OK' if egal else 'ECART'}")
        ok = ok and egal
    print("RESULTAT :", "OK" if ok else "ECHEC")
    return ok


def main():
    p = argparse.ArgumentParser(description="Valide un fichier JSONL de messages")
    p.add_argument("fichier")
    p.add_argument("--attendu", type=int, help="nombre de messages attendu")
    a = p.parse_args()
    sys.exit(0 if valider(a.fichier, a.attendu) else 1)


if __name__ == "__main__":
    main()
