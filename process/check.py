# Count the rows of both tables and check that Silver has no duplicates.
from common import BRONZE, SILVER, get_spark

spark = get_spark("check")

bronze = spark.read.format("delta").load(BRONZE)
silver = spark.read.format("delta").load(SILVER)

print("Bronze lines:", bronze.count())
print("Silver events:", silver.count())
print("Duplicates in Silver:", silver.count() - silver.select("event_id").distinct().count())
silver.groupBy("event_type").count().show()
silver.show(5)
