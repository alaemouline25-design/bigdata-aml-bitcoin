"""Test minimal : Spark demarre-t-il, et Delta ecrit-il puis relit-il une table ?
A lancer depuis la racine du depot : python lakehouse/smoke_test_delta.py"""
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Session Spark locale avec les extensions Delta (configuration standard de Delta)
builder = (
    SparkSession.builder.appName("smoke-delta")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
# Ajoute le paquet Delta correspondant a la version de PySpark installee
spark = configure_spark_with_delta_pip(builder).getOrCreate()

chemin = "data/delta/_smoke"                       # relatif a la racine, ignore par Git
spark.range(5).write.format("delta").mode("overwrite").save(chemin)
spark.read.format("delta").load(chemin).show()     # doit afficher les id 0 a 4
print("Spark", spark.version)
spark.stop()
