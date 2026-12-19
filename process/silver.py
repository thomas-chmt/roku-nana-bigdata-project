# Silver: read Bronze, keep the valid events, and store each event_id only once.
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import BRONZE, CHECKPOINTS, SILVER, get_spark

spark = get_spark("silver")

schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("session_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("amount", T.DoubleType()),
])

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS delta.`{SILVER}` (
        event_id STRING, event_time TIMESTAMP, user_id STRING, session_id STRING,
        event_type STRING, product_id STRING, category STRING, country STRING, amount DOUBLE
    ) USING DELTA
""")


def clean(bronze_df):
    events = bronze_df.select(F.from_json("raw", schema).alias("e")).select("e.*")
    valid = events.filter(
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("user_id").isNotNull()
        & F.col("event_type").isNotNull()
    )
    return valid.dropDuplicates(["event_id"])


def merge_into_silver(batch_df, batch_id):
    clean(batch_df).createOrReplaceTempView("updates")
    # Insert only new events: if a batch is replayed after a crash, nothing is added twice.
    batch_df.sparkSession.sql(f"""
        MERGE INTO delta.`{SILVER}` s
        USING updates u
        ON s.event_id = u.event_id
        WHEN NOT MATCHED THEN INSERT *
    """)
    print("batch", batch_id, "merged")


query = (
    spark.readStream.format("delta").load(BRONZE)
    .writeStream.foreachBatch(merge_into_silver)
    .option("checkpointLocation", f"{CHECKPOINTS}/silver")
    .trigger(processingTime="15 seconds")
    .start()
)
print("Silver is running")
query.awaitTermination()
