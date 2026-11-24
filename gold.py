from pyspark.sql import functions as F

silver = spark.table("workspace.default.cfpb_silver")

gold = (
    silver
    .groupBy(
        F.date_trunc("month", "date_received").alias("month"),
        "product"
    )
    .agg(F.count("*").alias("complaint_count"))
)

gold.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.cfpb_gold")