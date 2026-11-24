from pyspark.sql import functions as F

# Read all JSONL files from the volume
df = spark.read.json(
    "/Volumes/workspace/default/cfpb_raw/*.jsonl"
)

raw_count = df.count()
print("Raw records ingested:",raw_count)

# Add ingestion metadata
bronze = (df.withColumn("bronze_loaded_at", F.current_timestamp()))

# Save as a Delta table
bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.cfpb_bronze")

bronze_count = spark.table("workspace.default.cfpb_bronze").count()
print("Bronze records processed:",bronze_count)

if raw_count == bronze_count:
    print("All records ingested")
else:
    print("Data loss detected")