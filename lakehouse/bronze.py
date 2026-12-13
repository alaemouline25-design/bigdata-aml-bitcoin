"""Bronze : copie BRUTE des 3 CSV d'Elliptic dans des tables (aucune transformation métier).

Principe de la couche Bronze : on garde la donnée telle qu'elle est arrivée, pour pouvoir
tout reconstruire plus tard. Toutes les colonnes restent donc du TEXTE (pas de typage ici :
c'est le travail de la couche Silver). On ajoute seulement deux colonnes de traçabilité :
le fichier d'origine et l'heure d'ingestion.

Idempotence : la table est réécrite en entier (mode overwrite), donc relancer le script
ne crée aucun doublon.

Lancer depuis la racine du dépôt :   python -m lakehouse.bronze
"""
from pyspark.sql import functions as F

from lakehouse.config import (CSV_ARETES, CSV_CLASSES, CSV_FEATURES, creer_spark,
                              ecrire_table, lire_table)


def lire_csv_brut(spark, chemin, avec_en_tete):
    """Lit un CSV sans rien deviner (inferSchema=False : tout reste du texte)."""
    df = spark.read.csv(str(chemin), header=avec_en_tete, inferSchema=False)
    traces = [
        F.col("_metadata.file_path").alias("_source_file"),   # d'où vient la ligne
        F.current_timestamp().alias("_ingestion_time"),       # quand elle est entrée
    ]
    if avec_en_tete:
        return df.select("*", *traces)
    # features.csv n'a pas d'en-tête : Spark nomme les colonnes _c0, _c1, ...
    # On les renomme c000, c001, ... (noms simples, sans rien interpréter).
    renommees = [F.col(f"_c{i}").alias(f"c{i:03d}") for i in range(len(df.columns))]
    return df.select(*renommees, *traces)


def main():
    spark = creer_spark("bronze")
    tables = {
        # nom de table : (fichier, le fichier a-t-il un en-tête ?)
        "bronze_features": (CSV_FEATURES, False),
        "bronze_classes": (CSV_CLASSES, True),
        "bronze_aretes": (CSV_ARETES, True),
    }
    for nom, (chemin, entete) in tables.items():
        if not chemin.exists():
            raise FileNotFoundError(
                f"Fichier introuvable : {chemin}. Placez les CSV d'Elliptic dans data/raw/elliptic.")
        print(f"... {nom} : lecture de {chemin.name}", flush=True)
        ecrire_table(lire_csv_brut(spark, chemin, entete), nom)
        # On relit ce qui a été ÉCRIT (et non le CSV) pour vérifier la table elle-même
        relue = lire_table(spark, nom)
        print(f"    {nom} : {relue.count()} lignes, {len(relue.columns)} colonnes", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
