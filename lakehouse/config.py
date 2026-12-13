"""Configuration commune du projet : chemins, constantes, session Spark, lecture/écriture des tables.

Tout le monde importe d'ici, pour que les chemins et les règles du projet
(découpage temporel, noms de colonnes, valeurs attendues) soient définis UNE seule fois.

Les scripts se lancent depuis la RACINE du dépôt, avec -m :
    python -m lakehouse.bronze
"""
import os
from pathlib import Path

# --- Chemins -----------------------------------------------------------------
# AML_RACINE permet de relancer le code sur un autre dossier (utile pour des tests).
RACINE = Path(os.environ.get("AML_RACINE", Path(__file__).resolve().parent.parent))
RAW = RACINE / "data" / "raw" / "elliptic"      # CSV d'Elliptic (non versionnés)
DELTA = RACINE / "data" / "delta"               # tables Delta (non versionnées)
DOCS = RACINE / "docs"                          # rapports produits par le code

CSV_FEATURES = RAW / "elliptic_txs_features.csv"
CSV_CLASSES = RAW / "elliptic_txs_classes.csv"
CSV_ARETES = RAW / "elliptic_txs_edgelist.csv"

# Format des tables : "delta" par défaut. "parquet" ne sert qu'à tester le code
# sans accès Internet (Delta télécharge ses bibliothèques au premier lancement).
FORMAT = os.environ.get("AML_FORMAT", "delta")

# --- Colonnes ----------------------------------------------------------------
# features.csv : txId, pas de temps, puis 165 attributs (167 colonnes, mesuré).
# Répartition 93 locaux + 72 agrégés : d'après la description du jeu, À CONFIRMER
# dans Weber et al. (2019). Si elle est fausse, il suffit de changer N_LOCAL ici.
N_LOCAL = 93
N_AGREGE = 72
COLONNES_LOCALES = [f"local_{i:02d}" for i in range(1, N_LOCAL + 1)]
COLONNES_AGREGEES = [f"agg_{i:02d}" for i in range(1, N_AGREGE + 1)]
COLONNES_ATTRIBUTS = COLONNES_LOCALES + COLONNES_AGREGEES

# --- Étiquettes --------------------------------------------------------------
# Sens des classes : 1 = illicite, 2 = licite (d'après la description du jeu, à
# confirmer). Cohérent avec les effectifs mesurés : la classe minoritaire (4 545)
# est la classe 1, et les illicites sont minoritaires.
CLASSE_ILLICITE = "1"
CLASSE_LICITE = "2"
CLASSE_INCONNUE = "unknown"

# --- Découpage temporel (identique pour TOUS les modèles) --------------------
PAS_MIN = 1
PAS_MAX = 49
DERNIER_PAS_ENTRAINEMENT = 34   # entraînement : pas 1 à 34 ; test : pas 35 à 49
DERNIER_PAS_AJUSTEMENT = 28     # sous-ensemble de l'entraînement pour ajuster un modèle...
PREMIER_PAS_VALIDATION = 29     # ...et valider (pas 29 à 34) : choix du seuil, des époques

# --- Valeurs attendues (mesurées en J1) --------------------------------------
ATTENDU = {
    "transactions": 203769,
    "aretes": 234355,
    "unknown": 157205,
    "classe_1": 4545,
    "classe_2": 42019,
    "pas_min": 1,
    "pas_max": 49,
    "attributs": 165,
}


def creer_spark(nom="aml-lakehouse"):
    """Crée une session Spark locale, avec Delta si FORMAT == "delta"."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(nom)
        .master("local[*]")
        # Mémoire du pilote : 4 Go par défaut, modifiable (export SPARK_DRIVER_MEMORY=6g)
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.shuffle.partitions", "8")   # peu de données : peu de partitions
        .config("spark.ui.showConsoleProgress", "false")
    )
    if FORMAT == "delta":
        from delta import configure_spark_with_delta_pip

        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def chemin_table(nom):
    """Chemin disque d'une table (ex. 'silver_transactions')."""
    return str(DELTA / nom)


def ecrire_table(df, nom):
    """Écrit une table en mode 'overwrite' : relancer le script donne le même résultat
    (écriture idempotente, pas de doublons)."""
    (df.write.format(FORMAT).mode("overwrite")
       .option("overwriteSchema", "true").save(chemin_table(nom)))


def lire_table(spark, nom):
    """Lit une table écrite par ecrire_table."""
    return spark.read.format(FORMAT).load(chemin_table(nom))
