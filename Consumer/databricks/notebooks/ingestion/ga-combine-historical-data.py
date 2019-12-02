# Databricks notebook source
# This notebooks does the following:
# - For retail sites collect all data (for all months) and write this into one file.
# - For brand sites do the same.
# The data is written into two files since the schemas are slightly different.

# COMMAND ----------

def combine_data(source_path, output_path):
    # Read in files recursively. This assumes that all have the same schema. If not, see
    # https://spark.apache.org/docs/latest/sql-data-sources-parquet.html
    print("Reading in source path %s" % source_path)
    df = spark.read.parquet(source_path)      

    print("Source contains %s rows" % df.count())
    df.printSchema()
    print("Example rows:")
    df.show(5)
    print("Writing to %s" % output_path)
    df.coalesce(1).write.mode("overwrite").parquet(output_path)

# COMMAND ----------

combine_data(source_path = "dbfs:/mnt/root/consumerinsight/google-analytics/monthly/brand-sites/*/*/*",
             output_path = "dbfs:/mnt/root/consumerinsight/google-analytics/all-monthly-data/brand-sites/")

# COMMAND ----------

combine_data(source_path = "dbfs:/mnt/root/consumerinsight/google-analytics/monthly/retail-sites/*/*/*",
             output_path = "dbfs:/mnt/root/consumerinsight/google-analytics/all-monthly-data/retail-sites/")
