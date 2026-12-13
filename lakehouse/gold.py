"""Gold : tables PRÊTES POUR LE MACHINE LEARNING.

Gold ajoute à Silver ce dont les modèles ont besoin, sans toucher aux valeurs :
  - split         : "train" (pas de temps 1 à 34) ou "test" (35 à 49). Même découpage pour
                    TOUS les modèles ; il est défini une seule fois, dans config.py ;
  - est_etiquetee : vrai si la transaction est licite ou illicite (faux pour "unknown").

Deux tables :
  gold_transactions : TOUTES les transactions (y compris "unknown"). Les forêts aléatoires
                      filtrent est_etiquetee ; le GCN garde les "unknown" comme voisines dans
                      le graphe, seule la perte les ignore.
  gold_aretes       : les arêtes dont les deux extrémités existent (les orphelines sont écartées).

Lancer depuis la racine du dépôt :   python -m lakehouse.gold
"""
from pyspark.sql import functions as F

from lakehouse.config import DERNIER_PAS_ENTRAINEMENT, creer_spark, ecrire_table, lire_table


def construire_gold(transactions, aretes):
    gold_transactions = (
        transactions
        .withColumn("split", F.when(F.col("time_step") <= DERNIER_PAS_ENTRAINEMENT, "train")
                              .otherwise("test"))
        .withColumn("est_etiquetee", F.col("label").isNotNull())
    )
    gold_aretes = aretes.filter(F.col("pas_src").isNotNull() & F.col("pas_dst").isNotNull())
    return gold_transactions, gold_aretes


def main():
    spark = creer_spark("gold")
    gold_tx, gold_ar = construire_gold(lire_table(spark, "silver_transactions"),
                                       lire_table(spark, "silver_aretes"))
    ecrire_table(gold_tx, "gold_transactions")
    ecrire_table(gold_ar, "gold_aretes")
    tx = lire_table(spark, "gold_transactions")
    print("gold_transactions :", tx.count(), "lignes")
    print("gold_aretes       :", lire_table(spark, "gold_aretes").count(), "lignes")
    tx.groupBy("split", "etiquette").count().orderBy("split", "etiquette").show()
    spark.stop()


if __name__ == "__main__":
    main()
