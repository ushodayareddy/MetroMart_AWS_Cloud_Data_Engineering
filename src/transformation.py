"""Transform source CSV and streaming payloads using one contract and Spark engine."""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType,StructField,StringType,LongType,BooleanType
import os, sys

def spark_session():
    os.environ.setdefault("PYSPARK_PYTHON",sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON",sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP","127.0.0.1")
    spark=(SparkSession.builder.master("local[2]").appName("MetroMart Jyosthna Mission B C")
           .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","4")
           .config("spark.ui.enabled","false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def event_analytics(spark,state):
    rows=[(r["event_id"],r["event_type"],r["event_time"],r["ingestion_time"],r["latency_seconds"],r["late"],r["partition_date"],r["payload"]["order_id"],r["payload_json"]) for r in state["accepted"]]
    schema=StructType([StructField("event_id",StringType()),StructField("event_type",StringType()),StructField("event_time",StringType()),StructField("ingestion_time",StringType()),StructField("latency_seconds",LongType()),StructField("late",BooleanType()),StructField("event_date",StringType()),StructField("order_id",StringType()),StructField("payload_json",StringType())])
    events=spark.createDataFrame(rows,schema).withColumn("event_time",F.to_timestamp("event_time")).withColumn("ingestion_time",F.to_timestamp("ingestion_time")).withColumn("event_date",F.to_date("event_date"))
    # Rolling five-minute event windows evaluated every minute.
    counts=events.groupBy(F.window("event_time","5 minutes","1 minute").alias("window")).agg(
        F.sum(F.when(F.col("event_type")=="order",1).otherwise(0)).alias("order_event_count"),
        F.sum(F.when(F.col("event_type")=="payment",1).otherwise(0)).alias("payment_event_count")
    ).select(F.col("window.start").alias("window_start"),F.col("window.end").alias("window_end"),"order_event_count","payment_event_count")
    return events,counts
