from pyspark.sql import functions as F
from pyspark.sql import Window

bronze = spark.table("workspace.default.cfpb_bronze")

#deal with duplicate complaint IDs - if there are duplicates keep the record that has the most recent date_received
#Drop records without a complaint_id
#order by the tie-breaker (most recent first, with bronze_loaded_at as a deterministic tie-breaker for equal dates)
silver = bronze.filter(F.col("complaint_id").isNotNull())
print("Count after dropping null complaint_ids", silver.count())

window_spec = Window.partitionBy("complaint_id").orderBy(F.col("date_received").desc(), F.col("bronze_loaded_at").desc())

# Assign row numbers and filter for the top record using window function
silver = (
    silver.withColumn("row_num", F.row_number().over(window_spec))
      .filter(F.col("row_num") == 1)
      .drop("row_num")
)

print("Count after dropping duplicate compalints", silver.count())

#basic cleaning transformations
silver = (
    silver
    .withColumn("date_received", F.to_date("date_received")) #easier to read than timestamp
    .withColumn("date_sent_to_company", F.to_date("date_sent_to_company"))
    .withColumn("company", F.trim("company"))
    .withColumn("state", F.upper(F.trim("state")))
)

#if issue is closed and no public response provided then set company_public_response to "No Public Response"
silver = silver.withColumn(
    "company_public_response",
    F.when(
        F.col("company_public_response").isNull() & F.lower(F.col("company_response")).contains("closed"),
        F.lit("No Public Response"),
    ).otherwise(F.trim("company_public_response")),
)

silver_count = silver.count()
print("Silver records processed count:", silver_count)

silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.cfpb_silver")

silver_table_count = spark.table("workspace.default.cfpb_silver").count()
print("Records written to Silver table:", silver_table_count)

if silver_count == silver_table_count:
    print("All records processed")
else:
    print("WARNING: Not all records processed")