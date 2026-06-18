from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, window, count, sum as _sum
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

def main(kafka_bootstrap, input_topic, checkpoint_dir):
    spark = (SparkSession.builder
             .appName("fraud-streaming-job")
             .getOrCreate())

    raw_df = (spark.readStream
              .format("kafka")
              .option("kafka.bootstrap.servers", kafka_bootstrap)
              .option("subscribe", input_topic)
              .option("startingOffsets", "latest")
              .load())

    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("event_time", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("country", StringType(), True),
        StructField("label", StringType(), True),
    ])

    parsed = (raw_df
              .selectExpr("CAST(value AS STRING) as json_str")
              .select(from_json(col("json_str"), schema).alias("data"))
              .select("data.*"))

    clean = (parsed
    agg = (clean
           .withWatermark("event_time", "10 minutes")
           .groupBy(
               col("user_id"),
               window(col("event_time"), "5 minutes", "1 minute")
           )
           .agg(
               _sum("amount").alias("total_amount_5m"),
               count("*").alias("tx_count_5m")
           ))

    query = (agg.writeStream
             .outputMode("update")
             .option("checkpointLocation", checkpoint_dir)
             .format("console")
             .start())

    query.awaitTermination()

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka-bootstrap", required=True)
    parser.add_argument("--input-topic", required=True)
    parser.add_argument("--checkpoint-dir", required=True)
    args = parser.parse_args()

    main(args.kafka_bootstrap, args.input_topic, args.checkpoint_dir)          .withColumn("event_time", to_timestamp("event_time"))
             .na.drop(subset=["transaction_id", "user_id", "amount", "event_time"]))

   