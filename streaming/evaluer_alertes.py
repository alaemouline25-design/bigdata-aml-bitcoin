"""Évalue les alertes du rejeu (pas 35-49) avec les étiquettes de Gold, hors du flux.
Le direct n'a pas d'étiquettes : il n'est jamais évalué.

    python -m streaming.evaluer_alertes
"""
import sys

import pandas as pd

from lakehouse.config import DERNIER_PAS_ENTRAINEMENT, DOCS, creer_spark, lire_table
from streaming.base import ouvrir_base


def mesurer(alertes, etiquettes):
    """alertes : ensemble de txid ; etiquettes : colonnes txid et label (0 ou 1)."""
    predit = etiquettes["txid"].isin(alertes)
    reel = etiquettes["label"] == 1
    vp, fp, fn = int((predit & reel).sum()), int((predit & ~reel).sum()), int((~predit & reel).sum())
    precision = vp / (vp + fp) if vp + fp else 0
    rappel = vp / (vp + fn) if vp + fn else 0
    f1 = 2 * precision * rappel / (precision + rappel) if precision + rappel else 0
    return {"vp": vp, "fp": fp, "fn": fn, "precision": precision, "rappel": rappel, "f1": f1}


def main():
    base = ouvrir_base()
    alertes = pd.DataFrame(base.alertes.find(
        {"source": "replay", "time_step": {"$gt": DERNIER_PAS_ENTRAINEMENT}}, {"latence_s": 1}))
    if alertes.empty:
        sys.exit("Aucune alerte du rejeu (pas 35-49) dans MongoDB.")
    lots = list(base.lots.find())

    spark = creer_spark("evaluation-alertes")
    gold = (lire_table(spark, "gold_transactions")
            .filter(f"est_etiquetee AND time_step > {DERNIER_PAS_ENTRAINEMENT}")
            .selectExpr("CAST(txId AS STRING) AS txid", "CAST(label AS INT) AS label").toPandas())
    spark.stop()

    m = mesurer(set(alertes["_id"]), gold)
    q = alertes["latence_s"].quantile([0.5, 0.95])
    texte = f"""# J4 : mesures des alertes (rejeu, pas 35-49)

| Mesure | Résultat |
|---|---|
| Messages de rejeu traités (cumul des rejeux) | {sum(l['rejeu'] for l in lots)} |
| Messages rejetés | {sum(l['rejetes'] for l in lots)} |
| Alertes du rejeu | {len(alertes)} |
| dont transactions étiquetées | {m['vp'] + m['fp']} |
| Précision | {m['precision']:.3f} |
| Rappel | {m['rappel']:.3f} |
| F1 illicite | {m['f1']:.3f} |
| Vrais positifs / faux positifs / faux négatifs | {m['vp']} / {m['fp']} / {m['fn']} |
| Latence émission -> écriture, médiane | {q[0.5]:.1f} s |
| Latence émission -> écriture, 95e centile | {q[0.95]:.1f} s |

Précision et rappel portent seulement sur les transactions étiquetées. La latence est à 1 s près
(`event_time` est à la seconde) et suppose que Spark tournait pendant le rejeu.
"""
    (DOCS / "resultats_J4_alertes.md").write_text(texte, encoding="utf-8")
    print(texte)


if __name__ == "__main__":
    main()
