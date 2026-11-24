from pyspark.sql import functions as F

silver = spark.table("workspace.default.cfpb_silver")

#add new columns for date analytics
gold = (silver
        .withColumn("received_year", F.year("date_received"))
        .withColumn("received_month", F.month("date_received"))
        .withColumn("received_day", F.day("date_received"))
        .withColumn("days_to_send", F.datediff("date_sent_to_company","date_received"))
        .drop("tags") #drop because limited data
        )

#adding join to manual lookup table for nedw business segment column
segments = spark.table("workspace.default.segments")
gold = gold.join(segments,on=gold.product==segments.CFPB_product).drop(segments.CFPB_product) 

gold_count = gold.count()
print("Gold records processed count:", gold_count)

gold.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.cfpb_gold")

gold_table_count = spark.table("workspace.default.cfpb_gold").count()
print("Records written to Gold table:", gold_table_count)

if gold_count == gold_table_count:
    print("All records processed")
else:
    print("WARNING: Not all records processed")