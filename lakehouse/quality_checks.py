"""Contrôles qualité de la couche Silver.

Chaque contrôle compare une valeur MESURÉE à ce qu'on attend (valeurs relevées en J1,
dans config.ATTENDU). Trois statuts :
  OK     : conforme à l'attendu ;
  ECHEC  : écart anormal (le script se termine alors avec le code 1, utile pour Airflow) ;
  INFO   : simple constat à lire (ex. arêtes entre deux pas de temps), sans valeur attendue.

Sorties :
  docs/qualite_J2.json            tous les contrôles + le résumé du découpage temporel
  docs/qualite_J2_par_pas.csv     effectifs illicites / licites / inconnus pour CHAQUE pas de
                                  temps : indispensable pour juger du découpage entraînement / test

Lancer depuis la racine du dépôt :   python -m lakehouse.quality_checks
"""
import json
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

from lakehouse.config import (ATTENDU, COLONNES_ATTRIBUTS, DERNIER_PAS_ENTRAINEMENT, DOCS,
                              creer_spark, lire_table)


def verifier(spark):
    """Exécute les contrôles. Retourne (liste des contrôles, tableau par pas de temps en pandas)."""
    tx = lire_table(spark, "silver_transactions").cache()
    ar = lire_table(spark, "silver_aretes").cache()
    controles = []

    def noter(nom, statut, detail):
        controles.append({"controle": nom, "statut": statut, "detail": detail})
        print(f"[{statut:5}] {nom} : {detail}", flush=True)

    def egal(nom, mesure, attendu):
        noter(nom, "OK" if mesure == attendu else "ECHEC", f"mesuré {mesure}, attendu {attendu}")

    # --- Transactions -------------------------------------------------------
    n_tx = tx.count()
    egal("nombre de transactions", n_tx, ATTENDU["transactions"])
    egal("txId uniques (doublons = nombre - distincts)", n_tx - tx.select("txId").distinct().count(), 0)

    attributs_presents = [c for c in COLONNES_ATTRIBUTS if c in tx.columns]
    egal("nombre d'attributs", len(attributs_presents), ATTENDU["attributs"])

    pas = tx.agg(F.min("time_step").alias("min"), F.max("time_step").alias("max"),
                 F.sum(F.col("time_step").isNull().cast("int")).alias("vides")).first()
    egal("pas de temps minimum", pas["min"], ATTENDU["pas_min"])
    egal("pas de temps maximum", pas["max"], ATTENDU["pas_max"])
    egal("pas de temps vides", pas["vides"] or 0, 0)

    # Étiquettes : on compte les classes BRUTES, telles que lues dans le fichier
    classes = {r["classe_brute"]: r["n"] for r in
               tx.groupBy("classe_brute").agg(F.count("*").alias("n")).collect()}
    egal("classe brute 'unknown'", classes.get("unknown", 0), ATTENDU["unknown"])
    egal("classe brute '1'", classes.get("1", 0), ATTENDU["classe_1"])
    egal("classe brute '2'", classes.get("2", 0), ATTENDU["classe_2"])
    egal("classes brutes vides", classes.get(None, 0), 0)

    # Valeurs manquantes dans les attributs (une seule passe sur les 165 colonnes)
    manquantes = tx.agg(*[F.sum(F.col(c).isNull().cast("int")) for c in attributs_presents]).first()
    egal("valeurs manquantes dans les attributs", sum(v or 0 for v in manquantes), 0)

    # --- Arêtes -------------------------------------------------------------
    n_ar = ar.count()
    egal("nombre d'arêtes", n_ar, ATTENDU["aretes"])
    egal("arêtes orphelines (extrémité absente)",
         ar.filter(F.col("pas_src").isNull() | F.col("pas_dst").isNull()).count(), 0)
    # Les trois suivants sont des CONSTATS : ils renseignent le choix de construction du graphe.
    noter("arêtes entre deux pas de temps différents", "INFO",
          str(ar.filter(F.col("pas_src") != F.col("pas_dst")).count()))
    noter("arêtes dupliquées", "INFO",
          str(n_ar - ar.select("src", "dst").distinct().count()))
    noter("arêtes d'une transaction vers elle-même", "INFO",
          str(ar.filter(F.col("src") == F.col("dst")).count()))

    # --- Tableau par pas de temps ------------------------------------------
    def compter(etiquette):
        return F.sum(F.when(F.col("etiquette") == etiquette, 1).otherwise(0))

    par_pas = (tx.groupBy("time_step")
                 .agg(F.count("*").alias("n_transactions"),
                      compter("illicite").alias("n_illicites"),
                      compter("licite").alias("n_licites"),
                      compter("inconnu").alias("n_inconnues"))
                 .orderBy("time_step").toPandas())
    etiquetees = par_pas["n_illicites"] + par_pas["n_licites"]
    par_pas["pct_illicite_parmi_etiquetees"] = (
        100 * par_pas["n_illicites"] / etiquetees.where(etiquetees > 0)).round(2)
    return controles, par_pas


def main():
    spark = creer_spark("qualite")
    controles, par_pas = verifier(spark)
    spark.stop()

    DOCS.mkdir(exist_ok=True)
    par_pas.to_csv(DOCS / "qualite_J2_par_pas.csv", index=False)

    # Résumé du découpage temporel : combien d'illicites dans l'entraînement et dans le test ?
    def resume(masque):
        p = par_pas[masque]
        return {"pas": [int(p["time_step"].min()), int(p["time_step"].max())],
                "n_illicites": int(p["n_illicites"].sum()),
                "n_licites": int(p["n_licites"].sum()),
                "n_inconnues": int(p["n_inconnues"].sum())}

    rapport = {
        "horodatage_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "controles": controles,
        "decoupage": {"entrainement": resume(par_pas["time_step"] <= DERNIER_PAS_ENTRAINEMENT),
                      "test": resume(par_pas["time_step"] > DERNIER_PAS_ENTRAINEMENT)},
    }
    (DOCS / "qualite_J2.json").write_text(json.dumps(rapport, indent=2, ensure_ascii=False),
                                          encoding="utf-8")
    echecs = [c for c in controles if c["statut"] == "ECHEC"]
    print(f"\n{len(controles)} contrôles, {len(echecs)} échec(s). Rapport : docs/qualite_J2.json")
    print("Découpage :", json.dumps(rapport["decoupage"], ensure_ascii=False))
    sys.exit(1 if echecs else 0)


if __name__ == "__main__":
    main()
