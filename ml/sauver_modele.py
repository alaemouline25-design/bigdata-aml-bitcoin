"""Entraîne la forêt aléatoire sur les pas 1-34 et l'enregistre pour le streaming (J4).
Même protocole que ml/rf.py : le seuil est choisi sur la validation (pas 29-34), jamais sur le test.

    python -m ml.sauver_modele
"""
import argparse

import joblib
from sklearn.ensemble import RandomForestClassifier

from lakehouse.config import RACINE
from ml.common import charger_gold, choisir_seuil, colonnes_entree, dans_plage
from ml.rf import hyperparametres

CHEMIN = RACINE / "data" / "modeles" / "rf_tous.joblib"


def entrainer(lab, cols, plage, graine):
    d = lab[dans_plage(lab["time_step"], plage)]
    modele = RandomForestClassifier(**hyperparametres(graine))
    return modele.fit(d[cols].to_numpy(), d["label"].astype(int).to_numpy())


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--graine", type=int, default=0)
    a = p.parse_args()

    tx, _ = charger_gold()
    lab = tx[tx["est_etiquetee"]]
    cols = colonnes_entree("tous")

    validation = lab[dans_plage(lab["time_step"], "validation")]
    provisoire = entrainer(lab, cols, "ajustement", a.graine)
    scores = provisoire.predict_proba(validation[cols].to_numpy())[:, 1]
    seuil = choisir_seuil(validation["label"].astype(int), scores)

    final = entrainer(lab, cols, "entrainement", a.graine)
    CHEMIN.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({"modele": final, "seuil": seuil, "colonnes": cols, "graine": a.graine}, CHEMIN)
    print(f"Modèle enregistré : {CHEMIN} (seuil {seuil:.4f})")


if __name__ == "__main__":
    main()
