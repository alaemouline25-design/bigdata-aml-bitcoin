"""GCN (réseau de neurones sur graphe) en PyTorch pur, avec le MÊME protocole que la forêt aléatoire.

    python -m ml.gcn --features local     # entrée : attributs locaux ; la structure vient du graphe
    python -m ml.gcn --features tous      # entrée : locaux + agrégés (variante)

Pourquoi `--features local` pour la comparaison principale : la forêt aléatoire "local" ne voit
que la transaction ; le GCN "local" reçoit les MÊMES colonnes mais, en plus, il agrège les
voisins par le graphe. La différence mesure donc l'apport de la structure, à colonnes égales.
La forêt "tous" mesure, elle, ce que donnent des agrégats de voisins fournis sous forme de colonnes.

Choix de construction (à pouvoir expliquer) :
  - Graphe NON ORIENTÉ : chaque arête est symétrisée, et chaque noeud reçoit une boucle sur lui-même.
  - Graphe INDUCTIF : l'ajustement, la validation, l'entraînement final et le test utilisent chacun
    le SOUS-GRAPHE de leurs pas de temps (noeuds et arêtes de la plage uniquement). Aucune information
    du test ne circule vers l'entraînement, même si des arêtes relient des pas de temps différents.
  - Les noeuds "unknown" restent dans le graphe (ils transmettent de l'information à leurs voisins)
    mais la perte et les métriques ne portent que sur les noeuds étiquetés.
  - Normalisation des attributs (moyenne et écart-type) calculée sur les noeuds de la plage
    d'apprentissage, puis appliquée telle quelle à la validation et au test.
  - Déséquilibre : la perte donne plus de poids aux illicites (pos_weight = licites / illicites).
  - Hyperparamètres FIXES, non réglés (comme pour la forêt aléatoire).
"""
import argparse
import copy
import warnings

import numpy as np
import pandas as pd
import scipy.sparse as sp
import torch
import torch.nn as nn
from sklearn.metrics import average_precision_score

from ml.common import (PLAGES, afficher_resume, choisir_seuil, colonnes_entree, dans_plage,
                       evaluer, evaluer_par_pas, sauvegarder)

# Avertissement de torch sans conséquence sur les matrices creuses construites ici
warnings.filterwarnings("ignore", message="Sparse invariant checks")

HYPERPARAMETRES = {"couches_cachees": 64, "dropout": 0.5, "taux_apprentissage": 0.01,
                   "weight_decay": 5e-4, "epoques_max": 200, "patience": 30}


class GCN(nn.Module):
    """Deux couches de convolution : sortie = A_norm . relu(A_norm . X . W1) . W2  (un score par noeud)."""

    def __init__(self, d_entree, d_cache, dropout):
        super().__init__()
        self.lineaire1 = nn.Linear(d_entree, d_cache)
        self.lineaire2 = nn.Linear(d_cache, 1)
        self.dropout = nn.Dropout(dropout)

    def forward(self, a_norm, x):
        h = torch.relu(torch.sparse.mm(a_norm, self.lineaire1(x)))   # agrège les voisins
        h = self.dropout(h)
        return torch.sparse.mm(a_norm, self.lineaire2(h)).squeeze(-1)  # logit de la classe illicite


def statistiques(noeuds, cols):
    """Moyenne et écart-type des attributs (calculés sur la plage d'apprentissage seulement)."""
    valeurs = noeuds[cols].to_numpy(dtype=np.float32)
    ecart = valeurs.std(axis=0)
    return valeurs.mean(axis=0), np.where(ecart < 1e-8, 1.0, ecart).astype(np.float32)


def construire_graphe(tx, aretes, plage, cols, stats):
    """Sous-graphe d'une plage de pas de temps : matrice d'adjacence normalisée, attributs, étiquettes."""
    debut, fin = plage
    noeuds = tx[tx["time_step"].between(debut, fin)].reset_index(drop=True)
    position = pd.Series(np.arange(len(noeuds)), index=noeuds["txId"].to_numpy())

    # On ne garde que les arêtes dont LES DEUX extrémités sont dans la plage
    gardees = aretes[aretes["pas_src"].between(debut, fin) & aretes["pas_dst"].between(debut, fin)]
    src = position.reindex(gardees["src"].to_numpy()).to_numpy()
    dst = position.reindex(gardees["dst"].to_numpy()).to_numpy()
    ok = ~(np.isnan(src) | np.isnan(dst))
    src, dst = src[ok].astype(np.int64), dst[ok].astype(np.int64)

    n = len(noeuds)
    a = sp.coo_matrix((np.ones(len(src), dtype=np.float32), (src, dst)), shape=(n, n))
    a = (a + a.T).tocsr()                       # non orienté
    a.data[:] = 1.0                             # arêtes en double ou aller-retour : comptées une fois
    a = a - sp.diags(a.diagonal())              # retire d'éventuelles boucles existantes...
    a.eliminate_zeros()
    a = a + sp.eye(n, dtype=np.float32, format="csr")   # ...puis ajoute exactement une boucle par noeud
    d = 1.0 / np.sqrt(np.asarray(a.sum(axis=1)).ravel())
    a = (sp.diags(d.astype(np.float32)) @ a @ sp.diags(d.astype(np.float32))).tocoo()
    indices = torch.tensor(np.vstack([a.row, a.col]), dtype=torch.long)
    a_norm = torch.sparse_coo_tensor(indices, torch.tensor(a.data, dtype=torch.float32), (n, n)).coalesce()

    moyenne, ecart = stats
    x = torch.tensor((noeuds[cols].to_numpy(dtype=np.float32) - moyenne) / ecart)
    return {
        "A": a_norm, "X": x,
        "y": torch.tensor(noeuds["label"].fillna(0).to_numpy(dtype=np.float32)),
        "masque": torch.tensor(noeuds["est_etiquetee"].to_numpy(dtype=bool)),
        "pas": noeuds["time_step"].to_numpy(),
        "n_noeuds": n, "n_aretes": int(len(src)),
    }


def scores_etiquetes(modele, graphe):
    """Probabilité d'être illicite pour les noeuds ÉTIQUETÉS du graphe."""
    modele.eval()
    with torch.no_grad():
        logits = modele(graphe["A"], graphe["X"])
        return torch.sigmoid(logits)[graphe["masque"]].numpy()


def entrainer(graphe, graine, epoques, graphe_val=None):
    """Entraîne le GCN. Avec un graphe de validation : arrêt anticipé sur la PR-AUC de validation
    et retour du meilleur état. Retourne (modèle, nombre d'époques retenu)."""
    h = HYPERPARAMETRES
    torch.manual_seed(graine)
    np.random.seed(graine)
    modele = GCN(graphe["X"].shape[1], h["couches_cachees"], h["dropout"])
    optimiseur = torch.optim.Adam(modele.parameters(), lr=h["taux_apprentissage"],
                                  weight_decay=h["weight_decay"])
    masque, y = graphe["masque"], graphe["y"]
    n_illicites = float(y[masque].sum())
    n_licites = float(masque.sum()) - n_illicites
    perte = nn.BCEWithLogitsLoss(pos_weight=torch.tensor([n_licites / max(n_illicites, 1.0)]))

    y_val = graphe_val["y"][graphe_val["masque"]].numpy() if graphe_val is not None else None
    meilleur_score, meilleure_epoque, meilleur_etat, sans_progres = -1.0, epoques, None, 0
    for epoque in range(1, epoques + 1):
        modele.train()
        optimiseur.zero_grad()
        logits = modele(graphe["A"], graphe["X"])
        perte(logits[masque], y[masque]).backward()
        optimiseur.step()
        if graphe_val is not None and y_val.sum() > 0:
            score = average_precision_score(y_val, scores_etiquetes(modele, graphe_val))
            if score > meilleur_score:
                meilleur_score, meilleure_epoque, sans_progres = score, epoque, 0
                meilleur_etat = copy.deepcopy(modele.state_dict())
            else:
                sans_progres += 1
                if sans_progres >= h["patience"]:
                    break
    if meilleur_etat is not None:
        modele.load_state_dict(meilleur_etat)
    return modele, meilleure_epoque


def executer_une_graine(tx, aretes, jeu, graine):
    """Protocole complet pour une graine (même enchaînement que la forêt aléatoire)."""
    cols = colonnes_entree(jeu)
    h = HYPERPARAMETRES

    # 1-2. Ajustement sur les pas 1-28 (arrêt anticipé sur 29-34), puis choix du seuil sur 29-34
    stats = statistiques(tx[dans_plage(tx["time_step"], "ajustement")], cols)
    g_ajust = construire_graphe(tx, aretes, PLAGES["ajustement"], cols, stats)
    g_valid = construire_graphe(tx, aretes, PLAGES["validation"], cols, stats)
    modele, epoques = entrainer(g_ajust, graine, h["epoques_max"], g_valid)
    scores_val = scores_etiquetes(modele, g_valid)
    y_val = g_valid["y"][g_valid["masque"]].numpy().astype(int)
    seuil = choisir_seuil(y_val, scores_val)

    # 3. Entraînement final sur les pas 1-34, avec le nombre d'époques retenu
    stats = statistiques(tx[dans_plage(tx["time_step"], "entrainement")], cols)
    g_final = construire_graphe(tx, aretes, PLAGES["entrainement"], cols, stats)
    g_test = construire_graphe(tx, aretes, PLAGES["test"], cols, stats)
    final, _ = entrainer(g_final, graine, epoques)

    # 4. Test sur les pas 35-49, avec le seuil de la validation
    scores_test = scores_etiquetes(final, g_test)
    y_test = g_test["y"][g_test["masque"]].numpy().astype(int)
    pas_test = g_test["pas"][g_test["masque"].numpy()]
    return {
        "graine": graine,
        "epoques_retenues": int(epoques),
        "aretes": {"ajustement": g_ajust["n_aretes"], "test": g_test["n_aretes"]},
        "validation": evaluer(y_val, scores_val, seuil),
        "test": evaluer(y_test, scores_test, seuil),
        "test_par_pas": evaluer_par_pas(pas_test, y_test, scores_test, seuil),
    }


def main():
    p = argparse.ArgumentParser(description="GCN : protocole commun")
    p.add_argument("--features", choices=["local", "tous"], required=True)
    p.add_argument("--graines", type=int, nargs="+", default=[0, 1, 2])
    p.add_argument("--epoques-max", type=int, default=HYPERPARAMETRES["epoques_max"])
    p.add_argument("--patience", type=int, default=HYPERPARAMETRES["patience"])
    a = p.parse_args()
    # Les réglages choisis en ligne de commande remplacent les valeurs par défaut ; le nom du
    # fichier de résultats les rappelle, pour ne pas écraser les résultats précédents.
    HYPERPARAMETRES["epoques_max"] = a.epoques_max
    HYPERPARAMETRES["patience"] = a.patience
    nom_modele = ("gcn" if (a.epoques_max, a.patience) == (200, 30)
                  else f"gcn_e{a.epoques_max}_p{a.patience}")

    from ml.common import charger_gold
    tx, aretes = charger_gold()
    resultats = []
    for graine in a.graines:
        print(f"... GCN, colonnes={a.features}, graine={graine}", flush=True)
        r = executer_une_graine(tx, aretes, a.features, graine)
        print(f"    {r['epoques_retenues']} époques ; test : F1 illicite "
              f"{r['test']['f1_illicite']:.4f}, PR-AUC {r['test']['pr_auc']:.4f}")
        resultats.append(r)
    chemin, resume = sauvegarder(nom_modele, a.features, HYPERPARAMETRES, resultats)
    afficher_resume(nom_modele, a.features, resume)
    print("Résultats :", chemin)


if __name__ == "__main__":
    main()
