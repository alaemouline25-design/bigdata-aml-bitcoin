"""Éléments COMMUNS à tous les modèles (forêt aléatoire, GCN).

Pour une comparaison juste, tous les modèles passent par ce fichier :
  - le même découpage temporel,
  - les mêmes jeux de colonnes d'entrée,
  - les mêmes métriques (F1 de la classe illicite, PR-AUC, précision, rappel),
  - la même façon de choisir le seuil de décision.

PROTOCOLE (identique pour chaque modèle et chaque graine) :
  1. Ajustement  : le modèle apprend sur les pas 1 à 28 (transactions étiquetées).
  2. Validation  : sur les pas 29 à 34, on choisit le seuil qui maximise le F1 illicite
                   (et, pour le GCN, le nombre d'époques). Le test n'est JAMAIS utilisé ici.
  3. Entraînement final : le modèle est réentraîné sur les pas 1 à 34.
  4. Test        : évaluation sur les pas 35 à 49, avec le seuil choisi à l'étape 2.
Les transactions "unknown" ne servent ni à l'apprentissage ni à l'évaluation.
"""
import json
from datetime import datetime, timezone

import numpy as np
from sklearn.metrics import (average_precision_score, confusion_matrix, f1_score,
                             precision_recall_curve, precision_score, recall_score)

from lakehouse.config import (COLONNES_ATTRIBUTS, COLONNES_LOCALES, DERNIER_PAS_AJUSTEMENT,
                              DERNIER_PAS_ENTRAINEMENT, DOCS, PAS_MAX, PAS_MIN,
                              PREMIER_PAS_VALIDATION)

# Plages de pas de temps (bornes incluses)
PLAGES = {
    "ajustement": (PAS_MIN, DERNIER_PAS_AJUSTEMENT),
    "validation": (PREMIER_PAS_VALIDATION, DERNIER_PAS_ENTRAINEMENT),
    "entrainement": (PAS_MIN, DERNIER_PAS_ENTRAINEMENT),
    "test": (DERNIER_PAS_ENTRAINEMENT + 1, PAS_MAX),
}

# Jeux de colonnes d'entrée : "local" (attributs de la transaction seule) ou
# "tous" (locaux + agrégés sur les voisins).
JEUX_COLONNES = {"local": COLONNES_LOCALES, "tous": COLONNES_ATTRIBUTS}


def colonnes_entree(jeu):
    if jeu not in JEUX_COLONNES:
        raise ValueError(f"jeu de colonnes inconnu : {jeu} (choix : {list(JEUX_COLONNES)})")
    return JEUX_COLONNES[jeu]


def dans_plage(pas, nom_plage):
    """Masque booléen : les pas de temps de `pas` sont-ils dans la plage ?"""
    debut, fin = PLAGES[nom_plage]
    return (pas >= debut) & (pas <= fin)


def charger_gold():
    """Lit les tables Gold et les convertit en pandas (tables petites : ~200 000 lignes)."""
    from lakehouse.config import creer_spark, lire_table

    spark = creer_spark("ml")
    try:  # transfert plus rapide si pyarrow est installé (sinon Spark se replie seul)
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    except Exception:
        pass
    tx = lire_table(spark, "gold_transactions").toPandas()
    aretes = lire_table(spark, "gold_aretes").toPandas()
    spark.stop()
    # Ordre fixe (Spark ne garantit aucun ordre) : indispensable pour la reproductibilité
    tx = tx.sort_values("txId").reset_index(drop=True)
    tx["label"] = tx["label"].astype(float)          # les "unknown" deviennent NaN
    tx["est_etiquetee"] = tx["est_etiquetee"].astype(bool)
    return tx, aretes


def choisir_seuil(y, scores):
    """Seuil qui maximise le F1 de la classe illicite (à appeler sur la VALIDATION uniquement)."""
    precision, rappel, seuils = precision_recall_curve(y, scores)
    if len(seuils) == 0:
        return 0.5
    # precision et rappel ont un élément de plus que seuils : on aligne en retirant le dernier
    f1 = 2 * precision * rappel / np.maximum(precision + rappel, 1e-12)
    return float(seuils[int(np.argmax(f1[:-1]))])


def evaluer(y, scores, seuil):
    """Métriques de la classe illicite (label = 1) pour un seuil donné.
    pr_auc = aire sous la courbe précision-rappel, estimée par la précision moyenne
    (average_precision_score) : elle ne dépend pas du seuil."""
    y = np.asarray(y).astype(int)
    scores = np.asarray(scores, dtype=float)
    prediction = (scores >= seuil).astype(int)
    tn, fp, fn, tp = confusion_matrix(y, prediction, labels=[0, 1]).ravel()
    return {
        "seuil": float(seuil),
        "precision": float(precision_score(y, prediction, zero_division=0)),
        "rappel": float(recall_score(y, prediction, zero_division=0)),
        "f1_illicite": float(f1_score(y, prediction, zero_division=0)),
        "pr_auc": float(average_precision_score(y, scores)) if y.sum() > 0 else None,
        "tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp),
        "n_illicites": int(y.sum()), "n_evaluees": int(len(y)),
    }


def evaluer_par_pas(pas, y, scores, seuil):
    """F1 illicite pour CHAQUE pas de temps du test : montre la variabilité dans le temps."""
    pas, y = np.asarray(pas), np.asarray(y).astype(int)
    prediction = (np.asarray(scores, dtype=float) >= seuil).astype(int)
    lignes = []
    for p in sorted(set(pas.tolist())):
        m = pas == p
        n_ill = int(y[m].sum())
        lignes.append({"time_step": int(p), "n_illicites": n_ill,
                       "f1_illicite": float(f1_score(y[m], prediction[m], zero_division=0))
                       if n_ill > 0 else None})
    return lignes


def _moyenne_ecart(valeurs):
    v = [x for x in valeurs if x is not None]
    if not v:
        return {"moyenne": None, "ecart_type": None}
    return {"moyenne": float(np.mean(v)), "ecart_type": float(np.std(v))}


def sauvegarder(modele, jeu, hyperparametres, par_graine):
    """Écrit docs/resultats_ml_<modele>_<jeu>.json (résumé sur les graines + détail)."""
    cols = colonnes_entree(jeu)
    versions = {"numpy": np.__version__}
    try:
        import sklearn
        versions["scikit-learn"] = sklearn.__version__
    except ImportError:
        pass
    try:
        import torch
        versions["torch"] = torch.__version__
    except ImportError:
        pass
    rapport = {
        "modele": modele,
        "jeu_colonnes": jeu,
        "colonnes": {"nombre": len(cols), "premiere": cols[0], "derniere": cols[-1]},
        "decoupage": {nom: list(p) for nom, p in PLAGES.items()},
        "graines": [r["graine"] for r in par_graine],
        "hyperparametres": hyperparametres,
        "resume": {k: _moyenne_ecart([r["test"][k] for r in par_graine])
                   for k in ("f1_illicite", "pr_auc", "precision", "rappel")},
        "par_graine": par_graine,
        "versions": versions,
        "horodatage_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    DOCS.mkdir(exist_ok=True)
    chemin = DOCS / f"resultats_ml_{modele}_{jeu}.json"
    chemin.write_text(json.dumps(rapport, indent=2, ensure_ascii=False), encoding="utf-8")
    return chemin, rapport["resume"]


def afficher_resume(modele, jeu, resume):
    print(f"\n=== {modele} ({jeu}) : moyenne ± écart-type sur les graines ===")
    for k, v in resume.items():
        if v["moyenne"] is not None:
            print(f"  {k:12} {v['moyenne']:.4f} ± {v['ecart_type']:.4f}")
