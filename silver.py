from pyspark.sql import functions as F

bronze = spark.table("workspace.default.cfpb_bronze")

#deal with duplicate complaint IDs - keep most recent date?

#transformations
silver = (
    bronze
    .dropDuplicates(["complaint_id"])
    .withColumn("date_received", F.to_date("date_received"))
    .withColumn("company", F.trim("company"))
    .withColumn("state", F.upper(F.trim("state")))
    .filter(F.col("complaint_id").isNotNull())
)

silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.cfpb_silver")