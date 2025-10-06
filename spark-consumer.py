# spark_consumer.py
import json
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, to_timestamp, expr, sum as _sum, avg as _avg, countDistinct
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

from config import KAFKA_BROKER, KAFKA_TOPIC, ELASTICSEARCH_HOST, ES_INDEX_RAW, ES_INDEX_KPIS, TEMP_MIN, TEMP_MAX, PH_MIN, PH_MAX, CONTAM_THRESHOLD

# Définir le schéma du message JSON
schema = StructType([
    StructField("timestamp", StringType()),
    StructField("reactor_id", StringType()),
    StructField("lot_id", StringType()),
    StructField("temperature", DoubleType()),
    StructField("pH", DoubleType()),
    StructField("pressure", DoubleType()),
    StructField("rendement", DoubleType()),
    StructField("volume", DoubleType()),
    StructField("contamination", DoubleType()),
    StructField("produced_units", IntegerType()),
    StructField("status", StringType()),
])

def write_to_es(df, epoch_id):
    # appelé pour chaque micro-batch
    import pandas as pd
    from elasticsearch import Elasticsearch, helpers
    es = Elasticsearch([ELASTICSEARCH_HOST])

    if df.rdd.isEmpty():
        return

    pdf = df.toPandas()
    if pdf.empty:
        return

    # Indexer les events bruts
    actions_raw = []
    for _, row in pdf.iterrows():
        doc = row.to_dict()
        # standardiser timestamp
        if isinstance(doc.get("timestamp"), str):
            try:
                doc["_ts"] = doc["timestamp"]
            except:
                doc["_ts"] = datetime.utcnow().isoformat() + "Z"
        actions_raw.append({"_index": ES_INDEX_RAW, "_source": doc})

    if actions_raw:
        helpers.bulk(es, actions_raw)

    # Calculer KPIs par lot et global (localement ici)
    # On peut faire des groupings en Spark mais pour simplicité on calcule 2 KPIs basiques
    # Exemple: moyenne température par lot sur le micro-batch
    kpi_actions = []
    group = pdf.groupby("lot_id").agg({
        "temperature": "mean",
        "pH": "mean",
        "pressure": "mean",
        "rendement": "mean",
        "volume": "sum",
        "contamination": "mean",
        "produced_units": "sum"
    }).reset_index()

    for _, r in group.iterrows():
        kpi_doc = {
            "lot_id": r["lot_id"],
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "avg_temperature": float(r["temperature"]),
            "avg_pH": float(r["pH"]),
            "avg_pressure": float(r["pressure"]),
            "avg_rendement": float(r["rendement"]),
            "sum_volume": float(r["volume"]),
            "avg_contamination": float(r["contamination"]),
            "produced_units": int(r["produced_units"]),
            "alerts": []
        }
        # simple détection d'anomalies
        if kpi_doc["avg_temperature"] < TEMP_MIN or kpi_doc["avg_temperature"] > TEMP_MAX:
            kpi_doc["alerts"].append("temperature_out_of_range")
        if kpi_doc["avg_pH"] < PH_MIN or kpi_doc["avg_pH"] > PH_MAX:
            kpi_doc["alerts"].append("pH_out_of_range")
        if kpi_doc["avg_contamination"] > CONTAM_THRESHOLD:
            kpi_doc["alerts"].append("high_contamination")

        kpi_actions.append({"_index": ES_INDEX_KPIS, "_source": kpi_doc})

    if kpi_actions:
        helpers.bulk(es, kpi_actions)
    print(f"[write_to_es] Wrote {len(actions_raw)} raw and {len(kpi_actions)} kpi docs to ES")

if __name__ == "__main__":
    spark = SparkSession.builder.appName("biopharma-spark-consumer").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df_raw = (
        spark
        .readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # kafka value is bytes -> string
    df = df_raw.selectExpr("CAST(value AS STRING) as json_str")
    df = df.select(from_json(col("json_str"), schema).alias("data")).select("data.*")
    # convert timestamp field to timestamp type if necessary
    df = df.withColumn("ts", to_timestamp(col("timestamp")))

    # On peut ajouter des fenêtres temporelles: exemple fenêtre 1 minute glissant 30s
    windowed = df.withWatermark("ts", "2 minutes").groupBy(window(col("ts"), "1 minute", "30 seconds"), col("lot_id")).agg(
        _avg("temperature").alias("avg_temperature"),
        _avg("pH").alias("avg_pH"),
        _avg("pressure").alias("avg_pressure"),
        _avg("rendement").alias("avg_rendement"),
        _sum("volume").alias("sum_volume"),
        _sum("produced_units").alias("produced_units")
    )

    # Pour record-level processing and indexing we use foreachBatch on original df (micro-batch)
    query = df.writeStream.foreachBatch(write_to_es).option("checkpointLocation", "/tmp/checkpoints/biopharma").start()
    query.awaitTermination()