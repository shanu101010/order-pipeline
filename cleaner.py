from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp

spark = SparkSession.builder.appName("cleaner").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = "order_id STRING, product STRING, quantity INT, price DOUBLE, created_at STRING"

orders = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
    .select(from_json(col("value").cast("string"), schema).alias("o"))
    .select("o.*")
    .withColumn("created_at", to_timestamp("created_at"))
    .withWatermark("created_at", "10 minutes")
    .dropDuplicatesWithinWatermark(["order_id"])
)

def save(batch, batch_id):
    batch.persist()
    good = batch.filter("price > 0")
    bad = batch.filter("price <= 0")
    good.write.mode("append").parquet("data/clean")
    bad.write.mode("append").parquet("data/bad")
    print(f"Batch {batch_id}: {good.count()} good, {bad.count()} bad")
    batch.unpersist()

(
    orders.writeStream.foreachBatch(save)
    .option("checkpointLocation", "data/checkpoint")
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination()
)
