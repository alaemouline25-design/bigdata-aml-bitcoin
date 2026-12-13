"""Silver : données TYPÉES, nommées et jointes, sans rien perdre.

Ce que fait cette couche :
  - transactions : txId et pas de temps en entiers, 165 attributs en décimaux, nommés
    local_01..local_93 et agg_01..agg_72 ; l'étiquette est jointe depuis le fichier des classes ;
  - arêtes : identifiants en entiers, avec le pas de temps de chaque extrémité (pour repérer
    d'éventuelles arêtes entre deux pas de temps et les arêtes orphelines).

Ce qu'elle NE fait PAS :
  - elle ne supprime rien : les transactions "unknown" restent (elles servent de voisines dans
    le graphe) ; les doublons éventuels ne sont pas masqués, le contrôle qualité les compte ;
  - elle n'invente aucune valeur manquante.

Étiquette : label = 1 (illicite), 0 (licite), vide (inconnue). La colonne d'origine
(classe_brute) est conservée pour pouvoir vérifier la conversion.

Lancer depuis la racine du dépôt :   python -m lakehouse.silver
"""
from pyspark.sql import functions as F

from lakehouse.config import (CLASSE_ILLICITE, CLASSE_LICITE, COLONNES_ATTRIBUTS, creer_spark,
                              ecrire_table, lire_table)


def construire_transactions(bronze_features, bronze_classes):
    """Bronze (texte) -> transactions typées avec étiquette."""
    # features.csv : c000 = txId, c001 = pas de temps, c002.. = les 165 attributs.
    n_attendu = 2 + len(COLONNES_ATTRIBUTS)
    colonnes_donnees = [c for c in bronze_features.columns if not c.startswith("_")]
    if len(colonnes_donnees) != n_attendu:
        raise ValueError(f"features : {len(colonnes_donnees)} colonnes trouvées, {n_attendu} attendues "
                         "(txId + pas de temps + attributs). Vérifier N_LOCAL / N_AGREGE dans config.py.")

    colonnes = [F.col("c000").cast("long").alias("txId"),
                F.col("c001").cast("int").alias("time_step")]
    # Le cast("double") d'un texte non numérique échoue bruyamment (mode ANSI de Spark 4) :
    # c'est voulu, une valeur illisible ne doit pas passer en silence.
    colonnes += [F.col(f"c{i + 2:03d}").cast("double").alias(nom)
                 for i, nom in enumerate(COLONNES_ATTRIBUTS)]
    attributs = bronze_features.select(*colonnes)

    classes = bronze_classes.select(F.col("txId").cast("long").alias("txId"),
                                    F.col("class").alias("classe_brute"))

    # Jointure à gauche : on part des transactions, aucune n'est perdue.
    tx = attributs.join(classes, on="txId", how="left")
    tx = tx.withColumn(
        "label",
        F.when(F.col("classe_brute") == CLASSE_ILLICITE, F.lit(1))
         .when(F.col("classe_brute") == CLASSE_LICITE, F.lit(0)),   # sinon : vide (inconnue)
    )
    tx = tx.withColumn(
        "etiquette",
        F.when(F.col("label") == 1, "illicite")
         .when(F.col("label") == 0, "licite")
         .otherwise("inconnu"),
    )
    # Ordre des colonnes : identité, étiquette, puis les attributs
    return tx.select("txId", "time_step", "classe_brute", "label", "etiquette", *COLONNES_ATTRIBUTS)


def construire_aretes(bronze_aretes, transactions):
    """Bronze (texte) -> arêtes typées, avec le pas de temps de chaque extrémité.
    Si une extrémité n'existe pas dans les transactions, son pas de temps est vide (arête orpheline)."""
    aretes = bronze_aretes.select(F.col("txId1").cast("long").alias("src"),
                                  F.col("txId2").cast("long").alias("dst"))
    pas = transactions.select("txId", "time_step")
    pas_src = pas.select(F.col("txId").alias("src"), F.col("time_step").alias("pas_src"))
    pas_dst = pas.select(F.col("txId").alias("dst"), F.col("time_step").alias("pas_dst"))
    return (aretes.join(pas_src, on="src", how="left")
                  .join(pas_dst, on="dst", how="left")
                  .select("src", "dst", "pas_src", "pas_dst"))


def main():
    spark = creer_spark("silver")
    transactions = construire_transactions(lire_table(spark, "bronze_features"),
                                           lire_table(spark, "bronze_classes"))
    ecrire_table(transactions, "silver_transactions")
    # On repart de la table ÉCRITE pour construire les arêtes (résultat identique, plus rapide)
    transactions = lire_table(spark, "silver_transactions")
    aretes = construire_aretes(lire_table(spark, "bronze_aretes"), transactions)
    ecrire_table(aretes, "silver_aretes")
    print("silver_transactions :", lire_table(spark, "silver_transactions").count(), "lignes")
    print("silver_aretes       :", lire_table(spark, "silver_aretes").count(), "lignes")
    spark.stop()


if __name__ == "__main__":
    main()
