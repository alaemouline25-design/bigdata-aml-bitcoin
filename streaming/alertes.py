"""J4 : lit Kafka, donne un score à chaque transaction, écrit les alertes dans MongoDB.

    python -m streaming.alertes              # tourne en continu (Ctrl+C pour arrêter)
    python -m streaming.alertes --une-fois   # traite ce qui est dans le topic, puis s'arrête
"""
import argparse
from datetime import datetime, timezone

import joblib
import pyspark
from pymongo import UpdateOne
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import COLONNES_ATTRIBUTS, RACINE
from streaming.base import ouvrir_base
from streaming.scoring import scorer_direct, scorer_rejeu

CHAMPS_DIRECT = ["fee", "size", "weight", "n_inputs", "n_outputs", "is_coinbase"]
SCHEMA = (
    "version INT, txid STRING, source STRING, event_time TIMESTAMP, "
    "fee BIGINT, size BIGINT, weight BIGINT, n_inputs BIGINT, n_outputs BIGINT, "
    "is_coinbase BOOLEAN, total_out_value BIGINT, time_step INT, "
    f"attributs STRUCT<{', '.join(f'{c}: DOUBLE' for c in COLONNES_ATTRIBUTS)}>"
)


def creer_session():
    paquet = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
    spark = (SparkSession.builder.appName("aml-alertes").master("local[*]")
             .config("spark.driver.memory", "2g")
             .config("spark.jars.packages", paquet)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def lire_kafka(spark, serveurs, topic, max_messages):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", serveurs)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", max_messages)
            .load())


def decoder(flux):
    m = (flux.select(F.col("key").cast("string").alias("cle"),
                     F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
         .select("cle", "m.*"))
    direct_ok = F.lit(True)
    for c in CHAMPS_DIRECT:
        direct_ok = direct_ok & F.col(c).isNotNull()
    rejeu_ok = F.col("time_step").isNotNull()
    for c in COLONNES_ATTRIBUTS:
        rejeu_ok = rejeu_ok & F.col(f"attributs.{c}").isNotNull()
    valide = ((F.col("version") == 1) & (F.col("cle") == F.col("txid"))
              & F.col("event_time").isNotNull()
              & (((F.col("source") == "live") & direct_ok)
                 | ((F.col("source") == "replay") & rejeu_ok)))
    return m.withColumn("valide", F.coalesce(valide, F.lit(False)))


def operation(tx, maintenant):
    """Upsert avec _id = txid. L'heure et la latence de la 1re écriture ne changent plus ensuite."""
    emission = tx["event_time"].to_pydatetime().replace(tzinfo=timezone.utc)
    alerte = {"source": tx["source"], "score": float(tx["score"]), "seuil": float(tx["seuil"]),
              "methode": tx["methode"], "motifs": tx["motifs"]}
    if tx["source"] == "replay":
        alerte["time_step"] = int(tx["time_step"])
    premiere = {"event_time": emission, "ecrit_le": maintenant,
                "latence_s": (maintenant - emission).total_seconds()}
    return UpdateOne({"_id": tx["txid"]}, {"$set": alerte, "$setOnInsert": premiere}, upsert=True)


def traiter_lot(lot, numero, base, paquet):
    # numéro du lot + identifiant de la requête : le même lot rejoué écrase sa propre ligne
    requete = lot.sparkSession.sparkContext.getLocalProperty("sql.streaming.queryId")
    df = lot.select("txid", "source", "event_time", "time_step", *CHAMPS_DIRECT,
                    "total_out_value", "valide", "attributs.*").toPandas()
    bons = df[df["valide"]].drop_duplicates("txid")
    rejeu, direct = bons[bons["source"] == "replay"], bons[bons["source"] == "live"]

    alertes = []
    if len(rejeu):
        alertes.append(scorer_rejeu(rejeu, paquet))
    if len(direct):
        alertes.append(scorer_direct(direct))
    alertes = [a[a["score"] >= a["seuil"]] for a in alertes]

    maintenant = datetime.now(timezone.utc)
    colonnes = ["txid", "source", "event_time", "time_step", "score", "seuil", "methode", "motifs"]
    ops = [operation(tx, maintenant) for a in alertes for tx in a[colonnes].to_dict("records")]
    if ops:
        base.alertes.bulk_write(ops, ordered=False)
    bilan = {"rejeu": int((df["valide"] & (df["source"] == "replay")).sum()),
             "direct": int((df["valide"] & (df["source"] == "live")).sum()),
             "rejetes": int((~df["valide"]).sum()), "alertes": len(ops), "ecrit_le": maintenant}
    base.lots.replace_one({"_id": f"{requete}-{numero}"}, bilan, upsert=True)
    print(f"lot {numero} : {len(df)} messages, {len(ops)} alertes, {bilan['rejetes']} rejetés", flush=True)


def compter_par_fenetre(messages):
    return (messages.filter("valide").select("source", "event_time")
            .withWatermark("event_time", "2 minutes")
            .groupBy(F.window("event_time", "1 minute"), "source").count()
            .select(F.col("window.start").alias("debut"), "source", F.col("count").alias("messages")))


def ecrire_fenetres(lot, numero, base):
    ops = []
    for f in lot.toPandas().to_dict("records"):
        debut = f["debut"].to_pydatetime().replace(tzinfo=timezone.utc)
        ops.append(UpdateOne({"_id": f"{f['source']}-{debut:%Y-%m-%dT%H:%M}"},
                             {"$set": {"source": f["source"], "debut": debut,
                                       "messages": int(f["messages"])}}, upsert=True))
    if ops:
        base.fenetres.bulk_write(ops, ordered=False)


def lancer(flux, base, paquet, points, une_fois):
    messages = decoder(flux)
    declencheur = {"availableNow": True} if une_fois else {"processingTime": "5 seconds"}
    alertes = (messages.writeStream.queryName("alertes")
               .foreachBatch(lambda lot, n: traiter_lot(lot, n, base, paquet))
               .option("checkpointLocation", f"{points}/alertes")
               .trigger(**declencheur).start())
    fenetres = (compter_par_fenetre(messages).writeStream.queryName("fenetres")
                .outputMode("update")
                .foreachBatch(lambda lot, n: ecrire_fenetres(lot, n, base))
                .option("checkpointLocation", f"{points}/fenetres")
                .trigger(**declencheur).start())
    return [alertes, fenetres]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--serveurs", default="localhost:9092")
    p.add_argument("--topic", default="transactions")
    p.add_argument("--max-messages", type=int, default=5000, help="taille maximale d'un lot")
    p.add_argument("--points", default=str(RACINE / "data" / "checkpoints"))
    p.add_argument("--modele", default=str(RACINE / "data" / "modeles" / "rf_tous.joblib"))
    p.add_argument("--une-fois", action="store_true")
    a = p.parse_args()

    paquet = joblib.load(a.modele)
    base = ouvrir_base()
    spark = creer_session()
    flux = lire_kafka(spark, a.serveurs, a.topic, a.max_messages)
    requetes = lancer(flux, base, paquet, a.points, a.une_fois)
    try:
        if a.une_fois:
            for r in requetes:
                r.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Arrêt demandé")
    finally:
        for r in requetes:
            r.stop()
        spark.stop()


if __name__ == "__main__":
    main()
