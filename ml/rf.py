"""Forêt aléatoire (modèle de référence), avec le protocole commun à tous les modèles.

Deux jeux de colonnes à comparer :
    python -m ml.rf --features local     # attributs de la transaction seule
    python -m ml.rf --features tous      # locaux + agrégés sur les voisins

Choix des hyperparamètres : FIXES et identiques pour toutes les graines et les deux jeux de
colonnes (pas de réglage fin), pour que la comparaison avec le GCN porte sur le type de modèle
et non sur un réglage plus poussé de l'un d'eux.
  - class_weight = "balanced_subsample" : compense le déséquilibre en donnant plus de poids
    aux illicites dans chaque arbre (pas de rééchantillonnage).
"""
import argparse

from sklearn.ensemble import RandomForestClassifier

from ml.common import (afficher_resume, choisir_seuil, colonnes_entree, dans_plage, evaluer,
                       evaluer_par_pas, sauvegarder)


def hyperparametres(graine):
    return {"n_estimators": 300, "class_weight": "balanced_subsample", "n_jobs": -1,
            "random_state": graine}


def executer_une_graine(tx, jeu, graine):
    """Protocole complet pour une graine. `tx` : table gold_transactions en pandas."""
    cols = colonnes_entree(jeu)
    lab = tx[tx["est_etiquetee"]]                      # "unknown" exclues de l'apprentissage et du test
    pas = lab["time_step"]

    ajustement = lab[dans_plage(pas, "ajustement")]
    validation = lab[dans_plage(pas, "validation")]
    entrainement = lab[dans_plage(pas, "entrainement")]
    test = lab[dans_plage(pas, "test")]

    # 1-2. Ajustement sur les pas 1-28, choix du seuil sur les pas 29-34
    modele = RandomForestClassifier(**hyperparametres(graine))
    modele.fit(ajustement[cols].to_numpy(), ajustement["label"].astype(int).to_numpy())
    scores_val = modele.predict_proba(validation[cols].to_numpy())[:, 1]
    seuil = choisir_seuil(validation["label"].astype(int), scores_val)

    # 3. Entraînement final sur les pas 1-34
    final = RandomForestClassifier(**hyperparametres(graine))
    final.fit(entrainement[cols].to_numpy(), entrainement["label"].astype(int).to_numpy())

    # 4. Test sur les pas 35-49, avec le seuil de la validation
    scores_test = final.predict_proba(test[cols].to_numpy())[:, 1]
    y_test = test["label"].astype(int)
    return {
        "graine": graine,
        "validation": evaluer(validation["label"].astype(int), scores_val, seuil),
        "test": evaluer(y_test, scores_test, seuil),
        "test_par_pas": evaluer_par_pas(test["time_step"], y_test, scores_test, seuil),
    }


def main():
    p = argparse.ArgumentParser(description="Forêt aléatoire : protocole commun")
    p.add_argument("--features", choices=["local", "tous"], required=True)
    p.add_argument("--graines", type=int, nargs="+", default=[0, 1, 2])
    a = p.parse_args()

    from ml.common import charger_gold
    tx, _ = charger_gold()
    resultats = []
    for graine in a.graines:
        print(f"... forêt aléatoire, colonnes={a.features}, graine={graine}", flush=True)
        r = executer_une_graine(tx, a.features, graine)
        print(f"    test : F1 illicite {r['test']['f1_illicite']:.4f}, PR-AUC {r['test']['pr_auc']:.4f}")
        resultats.append(r)
    chemin, resume = sauvegarder("rf", a.features, hyperparametres("variable"), resultats)
    afficher_resume("rf", a.features, resume)
    print("Résultats :", chemin)


if __name__ == "__main__":
    main()
