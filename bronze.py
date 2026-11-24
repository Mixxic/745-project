from pyspark.sql import functions as F

# Read all JSONL files from the volume
df = spark.read.json(
    "/Volumes/workspace/default/cfpb_raw/*.jsonl"
)

# Add ingestion metadata
bronze = (df.withColumn("bronze_loaded_at", F.current_timestamp()))

# Save as a Delta table
bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.cfpb_bronze")