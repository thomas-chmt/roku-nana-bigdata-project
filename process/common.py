from pyspark.sql import SparkSession

BRONZE = "/data/project/bronze"
SILVER = "/data/project/silver"
CHECKPOINTS = "/data/project/checkpoints"


def get_spark(name):
    spark = (
        SparkSession.builder.appName(name)
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
