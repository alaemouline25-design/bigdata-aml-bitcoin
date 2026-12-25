"""Rejeu d'Elliptic, pas de temps par pas de temps, vers un fichier ou vers Kafka.
Le fichier des classes n'est jamais lu : aucune étiquette ne peut fuiter."""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from jsonschema.validators import validator_for

SCHEMA = Path("docs/schema_message_tx.json")
CSV = "data/raw/elliptic/elliptic_txs_features.csv"


def charger_validateur(chemin=SCHEMA):
    schema = json.loads(Path(chemin).read_text(encoding="utf-8"))
    return validator_for(schema)(schema)


NOMS = [f"local_{i:02d}" for i in range(1, 94)] + [f"agg_{i:02d}" for i in range(1, 73)]


def construire_message(ligne):
    """Message 'replay' conforme au contrat version 1 (docs/schema_messages.md)."""
    return {
        "version": 1,
        "txid": str(int(ligne[0])),
        "source": "replay",
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "time_step": int(ligne[1]),
        "attributs": dict(zip(NOMS, map(float, ligne[2:]))),
    }


class EmetteurFichierRejeu:
    def __init__(self, chemin):
        Path(chemin).parent.mkdir(parents=True, exist_ok=True)
        self.f = open(chemin, "w", encoding="utf-8")

    def emettre(self, message):
        self.f.write(json.dumps(message, separators=(",", ":"), allow_nan=False) + "\n")

    def fermer(self):
        self.f.close()


def lire_gold():
    """Lit gold_transactions avec Spark et ne garde que txId, time_step et les 165 attributs :
    les colonnes d'étiquette de Gold ne sont jamais sélectionnées. Colonnes renumérotées 0, 1, 2...
    comme dans le CSV, pour que la suite du programme soit la même pour les deux sources."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # pour importer lakehouse
    from lakehouse.config import creer_spark, lire_table
    spark = creer_spark("rejeu")
    try:
        gold = lire_table(spark, "gold_transactions")
        pdf = (gold.select("txId", "time_step", *NOMS)
                   .orderBy("time_step", "txId")
                   .toPandas())
    finally:
        spark.stop()
    pdf.columns = range(pdf.shape[1])
    return pdf


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sortie", choices=["fichier", "kafka"], default="fichier")
    p.add_argument("--fichier", default="data/sorties/rejeu.jsonl")
    p.add_argument("--serveurs", default="localhost:9092")
    p.add_argument("--topic", default="transactions")
    p.add_argument("--csv", default=CSV)
    p.add_argument("--source", choices=["gold", "csv"], default="gold",
                   help="table gold_transactions (défaut) ou CSV brut")
    p.add_argument("--pas-min", type=int, default=1)
    p.add_argument("--pas-max", type=int, default=49)
    p.add_argument("--debit", type=float, default=0, help="messages/s ; 0 = sans limite")
    p.add_argument("--limite", type=int, default=0, help="nombre maximal ; 0 = tout")
    a = p.parse_args()

    validateur = charger_validateur()
    if a.source == "gold":
        print("Lecture de gold_transactions (Spark)...", flush=True)
        df = lire_gold()
    else:
        print("Lecture du CSV...", flush=True)
        df = pd.read_csv(a.csv, header=None)
    df = df[df[1].between(a.pas_min, a.pas_max)].sort_values(1, kind="stable")
    if a.limite:
        df = df.head(a.limite)
    if df.empty:
        sys.exit("Aucune transaction à rejouer.")

    # Contrôle du premier message AVANT d'envoyer quoi que ce soit
    premier = construire_message(next(df.itertuples(index=False, name=None)))
    erreurs = list(validateur.iter_errors(premier))
    if erreurs:
        for e in erreurs[:8]:
            print("NON CONFORME :", e.message[:200])
        schema = validateur.schema
        print("Champs du schéma :", list(schema.get("properties", {})))
        print("Champs obligatoires :", schema.get("required"))
        sys.exit("Rien n'a été envoyé : adapter construire_message().")

    if a.sortie == "kafka":
        from emetteur_kafka import EmetteurKafka
        emetteur = EmetteurKafka(a.serveurs, a.topic)
    else:
        emetteur = EmetteurFichierRejeu(a.fichier)

    debut, n = time.monotonic(), 0
    for ligne in df.itertuples(index=False, name=None):
        message = construire_message(ligne)
        validateur.validate(message)
        if a.debit > 0:                      # cadence calée sur l'heure de départ (sans dérive)
            attente = debut + n / a.debit - time.monotonic()
            if attente > 0:
                time.sleep(attente)
        emetteur.emettre(message)
        n += 1
        if n % 10000 == 0:
            print(f"{n}/{len(df)} (pas {message['time_step']})", flush=True)
    emetteur.fermer()
    duree = time.monotonic() - debut
    print(f"Terminé : {n} messages en {duree:.1f} s ({n / max(duree, 1e-9):.0f} msg/s)")


if __name__ == "__main__":
    main()
