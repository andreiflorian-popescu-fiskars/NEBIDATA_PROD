# Databricks notebook source
# MAGIC %md
# MAGIC ## Analysis of different timestamps in the `basket` table
# MAGIC 
# MAGIC The basket table contain various time stamps and in this notebook we analyze which is the "correct" timestamp to use
# MAGIC for modelling the "time of sale".
# MAGIC 
# MAGIC From the plots below we see that `CreatedDate` is somehow buffering data. IE., there are quiet periods followed by a large peak. 
# MAGIC On the other hand, the timestamps in `Date__c` do not show this behaviour. In addition `Date__c` also spans a longer time period. 
# MAGIC 
# MAGIC **Thus, `Date__c` seems to be the correct timestamp to use from the basket table.**

# COMMAND ----------

from pyspark.storagelevel import StorageLevel
import pyspark.sql.functions as f
import matplotlib.pyplot as plt

def load_csv(filepath):
    return (
        spark
            .read
            .format('csv')
            .options(header='true', inferSchema='true', delimiter = ';')
            .load(filepath)
    )

# COMMAND ----------

df_basket0 = load_csv("dbfs:/mnt/dl1/basket.txt").persist(StorageLevel.MEMORY_AND_DISK)

# COMMAND ----------

df_basket0.dtypes

# COMMAND ----------

display(df_basket0)

# COMMAND ----------

# Re-cast timestamp columns to correct type
ts_columns = ["CreatedDate", "LastModifiedDate", "SystemModstamp", "Date__c", "Created_Timestamp__c"]

for col_name in ts_columns:
    df_basket0 = df_basket0.withColumn(col_name, f.to_timestamp(f.col(col_name), 'yyyy-MM-dd HH:mm:ss'))

df_basket0 = df_basket0.persist(StorageLevel.MEMORY_AND_DISK)

# COMMAND ----------

df_timestamps = df_basket0.select(*[col_name for col_name, col_type in df_basket0.dtypes if col_type == 'timestamp'])
df_timestamps.dtypes

# COMMAND ----------

# Print null ratios for time stamp columns
nr_rows = df_timestamps.count()
for col_name in df_timestamps.columns:
    null_ratio = df_timestamps.filter(f.col(col_name).isNull()).count() / nr_rows
    print(col_name, null_ratio)

# COMMAND ----------

# Print date range for timestamps columns
for c in df_timestamps.columns:
    print([df_timestamps.agg({c: func}).collect() for func in ["min", "max"]])

# COMMAND ----------

def plot_data(df_timestamps, ts_col_name):
    df = df_timestamps.selectExpr(ts_col_name + " AS t").filter("t IS NOT NULL")

    # (year, day, nr_transations)
    df_plot = df.selectExpr("year(t) AS year", "dayofyear(t) AS day").groupby("year", "day").count().withColumnRenamed("count", "nr_transations")
    df_pandas = df_plot.toPandas()

    years_in_data = list(sorted(set(df_pandas['year'])))

    fig, axs = plt.subplots(nrows=len(years_in_data), ncols=1, sharex=True, figsize=(10, 1.2*len(years_in_data)))
    
    for k, year in enumerate(years_in_data):
        ax = axs[k]
        data = df_pandas[df_pandas['year'] == year]

        ax.plot(data["day"], data["nr_transations"], '.')
        ax.set_title(str(year))
        
    fig.tight_layout(pad=0.25)

    return fig
  
display(plot_data(df_timestamps, "Date__c"))

# COMMAND ----------

display(plot_data(df_timestamps, "CreatedDate"))

# COMMAND ----------


