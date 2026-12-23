"""Spark arrive-t-il à lire le topic ? Lecture par lot, à lancer depuis la racine."""
import pyspark
from pyspark.sql import SparkSession

# Connecteur Kafka de la même version que PySpark (téléchargé au premier lancement)
paquet = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
spark = (SparkSession.builder.appName("test-kafka").master("local[*]")
         .config("spark.jars.packages", paquet).getOrCreate())

df = (spark.read.format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "transactions")
      .option("startingOffsets", "earliest")
      .load())
print("Messages lus par Spark :", df.count())
df.selectExpr("CAST(key AS STRING) AS txid", "partition", "offset").show(5, truncate=False)
spark.stop()
