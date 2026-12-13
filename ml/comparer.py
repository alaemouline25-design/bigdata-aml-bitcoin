"""Tableau de comparaison des modèles, construit à partir des fichiers docs/resultats_ml_*.json.

    python -m ml.comparer

Produit docs/comparaison_modeles.md (à copier dans le rapport). Les chiffres viennent uniquement
des résultats enregistrés par ml.rf et ml.gcn : rien n'est saisi à la main.
"""
import json

from lakehouse.config import DOCS


def formater(valeur):
    if valeur["moyenne"] is None:
        return "n/a"
    return f"{valeur['moyenne']:.3f} ± {valeur['ecart_type']:.3f}"


def main():
    fichiers = sorted(DOCS.glob("resultats_ml_*.json"))
    if not fichiers:
        raise SystemExit("Aucun fichier docs/resultats_ml_*.json : lancez d'abord ml.rf et ml.gcn.")
    lignes = ["| Modèle | Colonnes d'entrée | F1 illicite | PR-AUC | Précision | Rappel | Graines |",
              "|---|---|---|---|---|---|---|"]
    for f in fichiers:
        r = json.loads(f.read_text(encoding="utf-8"))
        res = r["resume"]
        lignes.append(f"| {r['modele']} | {r['jeu_colonnes']} ({r['colonnes']['nombre']}) | "
                      f"{formater(res['f1_illicite'])} | {formater(res['pr_auc'])} | "
                      f"{formater(res['precision'])} | {formater(res['rappel'])} | {len(r['graines'])} |")
    decoupage = json.loads(fichiers[0].read_text(encoding="utf-8"))["decoupage"]
    note = (f"\nDécoupage temporel commun : entraînement pas {decoupage['entrainement'][0]}-"
            f"{decoupage['entrainement'][1]}, test pas {decoupage['test'][0]}-{decoupage['test'][1]} ; "
            "seuil choisi sur la validation (pas 29-34). Valeurs : moyenne ± écart-type sur les graines.\n")
    texte = "\n".join(lignes) + "\n" + note
    (DOCS / "comparaison_modeles.md").write_text(texte, encoding="utf-8")
    print(texte)


if __name__ == "__main__":
    main()
