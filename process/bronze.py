# Bronze: copy every Kafka message to a Delta table, without cleaning anything.
from pyspark.sql import functions as F

from common import BRONZE, CHECKPOINTS, get_spark

spark = get_spark("bronze")

kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "clicks")
    .option("startingOffsets", "earliest")
    .load()
)

bronze = kafka.select(
    F.col("value").cast("string").alias("raw"),
    "partition",
    "offset",
    F.current_timestamp().alias("ingested_at"),
)

query = (
    bronze.writeStream.format("delta")
    .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
    .trigger(processingTime="15 seconds")
    .start(BRONZE)
)
print("Bronze is running")
query.awaitTermination()
