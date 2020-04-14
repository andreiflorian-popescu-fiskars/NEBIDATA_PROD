# Databricks notebook source
from pyspark.storagelevel import StorageLevel
import pyspark.sql.functions as f

import itertools, collections, datetime
import numpy as np

import matplotlib.pyplot as plt
from matplotlib import gridspec

# COMMAND ----------

# MAGIC %sql 
# MAGIC REFRESH TABLE matias_joined_sales_data

# COMMAND ----------

df0 = spark.sql("select * from matias_joined_sales_data2").persist(StorageLevel.MEMORY_AND_DISK)
df0.count()

# COMMAND ----------

df = df0.filter("BasketTimestamp IS NOT NULL")
df.count()

# COMMAND ----------

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Analysis

# COMMAND ----------

display(df.groupby("ChannelCountry").count().orderBy("count", ascending=[0]))

# COMMAND ----------

display(df.groupby("Brand", "ChannelCountry").count().orderBy("count", ascending=[0]))

# COMMAND ----------

# MAGIC %md 
# MAGIC # Restrict to FI, Iittala

# COMMAND ----------

df_fiit = df.filter("ChannelCountry == 'FI' AND Brand == 'Iittala' AND CurrencyIsoCode=='EUR'").persist(StorageLevel.MEMORY_AND_DISK)
df_fiit.count()

# COMMAND ----------

def print_null_statistics(df):
  nr_rows = df.count()
  for col_name in df.columns:
      null_ratio = df.filter(f.col(col_name).isNull()).count() / nr_rows
      print(f"{col_name} ".ljust(40) + f"(null ratio {null_ratio})")
    
print_null_statistics(df_fiit)

# COMMAND ----------

display(df_fiit.groupby("ChannelName").count().orderBy("count", ascending=[0]))

# COMMAND ----------

df_sales_by_channel = df_fiit.groupby("ChannelName").agg(f.sum("Value")).orderBy("sum(Value)", ascending=[0])
display(df_sales_by_channel)

# COMMAND ----------

df_outlets = df_fiit.groupby("ChannelName").count().orderBy("count", ascending=[0]).toPandas()
top_10_outlets = list(df_outlets['ChannelName'][:10])
print(top_10_outlets)

# COMMAND ----------

fig, ax = plt.subplots(nrows=1, ncols=1, sharex=True, figsize=(12, 5))

for year in [2015, 2016, 2017, 2018, 2019, 2020, 2021]:
    ax.axvline(x=datetime.datetime(year, 1, 1), ymin=0, ymax=1, alpha=0.6, color="gray", dashes=[2, 4])

for channel_name in top_10_outlets[:10]:
    df_plot = (df_fiit
               #.filter(f.col("BasketTimestamp") > f.lit("2017-10-01"))
               .filter("ChannelName == '" + channel_name + "'")
               .select("Value", "BasketTimestamp")
              ).toPandas()
    df_plot.index = df_plot['BasketTimestamp']

    resampled = df_plot["Value"].resample("Y").sum().reset_index()
    ax.plot(resampled["BasketTimestamp"], resampled["Value"], 'o-', label=channel_name.upper())
    ax.set_ylabel('Yearly sales (EUR)')
    
ax.legend(loc='upper center', bbox_to_anchor=(0.5, 1.15), ncol=3, fancybox=False, shadow=False)
display(fig)

# COMMAND ----------

df_product_lines = df_fiit.groupby("ProductLine").count().orderBy("count", ascending=[0]).toPandas()
top_product_lines = list(df_product_lines['ProductLine'])
print(top_product_lines[:10])

# COMMAND ----------

fig, ax = plt.subplots(nrows=1, ncols=1, sharex=True, figsize=(12, 5))

for year in [2015, 2016, 2017, 2018, 2019, 2020, 2021]:
    ax.axvline(x=datetime.datetime(year, 1, 1), ymin=0, ymax=1, alpha=0.6, color="gray", dashes=[2, 4])

for product_line in top_product_lines[:10]:
    df_plot = (df_fiit
               #.filter(f.col("BasketTimestamp") > f.lit("2017-10-01"))
               .filter("ProductLine == '" + product_line + "'")
               .filter("ChannelName == 'Iittala-verkkokauppa'")
               .select("Value", "BasketTimestamp")
              ).toPandas()
    df_plot.index = df_plot['BasketTimestamp']

    resampled = df_plot["Value"].resample("Y").sum().reset_index()
    ax.plot(resampled["BasketTimestamp"], resampled["Value"], 'o-', label=product_line)
    ax.set_ylabel('Yearly sales (EUR)')
    
ax.legend(loc='upper center', bbox_to_anchor=(0.5, 1.15), ncol=3, fancybox=False, shadow=False)
#ax.legend(loc='upper center')
display(fig)

# COMMAND ----------

display(df_fiit.groupby("ProductLine").count().orderBy("count", ascending=[0]))

# COMMAND ----------

display(df_fiit.groupby("ProductHierarchyLevel3").count().orderBy("count", ascending=[0]))

# COMMAND ----------

# MAGIC %md
# MAGIC # Check that `Value`-column is total value (and not per-item value)

# COMMAND ----------

display(df)

# COMMAND ----------

# Find most sold products
df_fiit.groupby("ProductMetadataId").count().orderBy("count", ascending=[0]).show(5)

# COMMAND ----------

fig, ax = plt.subplots(nrows=1, ncols=1, sharex=True, figsize=(3, 3))

x = df_fiit.filter("ProductMetadataId == 'a0C58000003ike6EAA'").select("Value", "Amount").groupby("Amount").max()
#display(x)

data = x.toPandas()
ax.plot(data["Amount"], data["max(Value)"], 'o')
  
ax.legend()
display(fig)

# COMMAND ----------

# Note: Amount and Value can be negative (returns?)

"Percent of negative sales", df_fiit.filter("Value < 0").count() / df_fiit.count() * 100

# COMMAND ----------

display(df_fiit)

# COMMAND ----------

YEARS = [2014, 2015, 2016, 2017, 2018, 2019, 2020]

def get_data(df_spark):
  """
  Convert spark data frame into pandas data frame that can be plotted
  """
  df_plot = df_spark.toPandas() 

  df_plot.loc[:,'MonthNr'] = df_plot["BasketTimestamp"].apply(lambda x: x.month)
  df_plot.loc[:, "DayNr"] = df_plot["BasketTimestamp"].apply(lambda x: x.dayofyear)
  df_plot.loc[:, "WeekNr"] = df_plot["BasketTimestamp"].apply(lambda x: x.weekofyear)
  df_plot.loc[:, "QuarterNr"] = df_plot["BasketTimestamp"].apply(lambda x: x.quarter)
  df_plot.loc[:, "Year"] = df_plot["BasketTimestamp"].apply(lambda x: x.year)

  assert set(df_plot["QuarterNr"]) == {1, 2, 3, 4}
  assert set(df_plot["MonthNr"]) == {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
  # no sales data from all days, leap year included in data
  #assert set(range(1, 366 + 1)) > set(df_plot["DayNr"])
  assert set(df_plot["Year"]) == set(YEARS)

  return df_plot

# COMMAND ----------

def make_plot(df_spark_data, title):
    fig = plt.figure(constrained_layout=True, figsize=(12, 7),)
    gs = fig.add_gridspec(4, 4)

    ax_main = fig.add_subplot(gs[0:3, 0:3])
    ax_lower = fig.add_subplot(gs[3, 0:3], sharex=ax_main)

    # RHS: Q, M, W, D yearly plots
    ax_right_rhs = [fig.add_subplot(gs[k, 3]) for k in [0, 1, 2, 3]]

    ###

    df_plot = df_spark_data.toPandas() 
    df_plot.index = df_plot['BasketTimestamp']

    # --- plot 1 ---
    for timescale in ["Quaterly", "Monthly", "Weekly"]:
        resampled = df_plot["Value"].resample(timescale[0]).sum().reset_index()
        ax_main.plot(resampled["BasketTimestamp"], resampled["Value"], 'o-', label=timescale)

    # --- plot 2 ---
    resampled = df_plot["Value"].resample('D').sum().reset_index()
    ax_lower.plot(resampled["BasketTimestamp"], resampled["Value"], 'o-', label="Daily", color="c")

    for ax in [ax_main, ax_lower]:
        ax.legend(loc="upper left")
        for year in YEARS:
            ax.axvline(x=datetime.datetime(year, 1, 1), ymin=0, ymax=1, alpha=0.6, color="gray", dashes=[2, 4])
        #if CENSOR_AXES:
        #    ax.set_yticklabels([])

    # --- plots on RHS ---
    df_plot = get_data(df_spark_data)
    for k, dim in enumerate(["QuarterNr", "MonthNr", "WeekNr", "DayNr"]):
        # Agggregated data has columns: "Year", dim, "Value"
        data = df_plot.groupby(["Year", dim])["Value"].sum().reset_index()

        # last 7 of 8 color schema: https://colorbrewer2.org/#type=sequential&scheme=YlGnBu&n=4
        year_colors = list(reversed(['#edf8b1','#c7e9b4','#7fcdbb','#41b6c4','#1d91c0','#225ea8','#0c2c84']))

        for year in YEARS:
            year_data = data[data["Year"] == year]
            ax_right_rhs[k].plot(year_data[dim], year_data["Value"], '.-', label="-" + str(year)[2:], 
                                 linewidth=1, color=year_colors[2020-year])

        if k==0:
            ax_right_rhs[k].legend(loc='upper center', bbox_to_anchor=(0.45, 1.40), ncol=4, fancybox=False, shadow=False)
    
    fig.suptitle(title)
    return fig

# COMMAND ----------

x = (df_fiit.select("Value", "BasketTimestamp")
     #.sample(False, 0.5)
     #.withColumn("cd", f.to_date(f.col("CreatedDate"), 'yyyy-MM-dd'))
    )
display(make_plot(x, "All channels"))

# COMMAND ----------

df_fiit_simple = (df_fiit
                  .filter("ChannelName == 'Iittala webstore'")
                  .selectExpr("Value", "date(BasketTimestamp) AS SalesDay")
                 ).cache()

# COMMAND ----------

display(df_fiit_simple)

# COMMAND ----------

# MAGIC %md
# MAGIC # Sales by channel

# COMMAND ----------

df_plot = (df_fiit
     .filter(f.col("BasketTimestamp") < f.lit("2019-12-31"))
     .filter("ChannelName == 'Iittala webstore'")
    ).toPandas()
df_plot.index = df_plot["BasketTimestamp"]

#df_plot = pd.DataFrame(df_plot)

fig, axs = plt.subplots(nrows=5, ncols=1, sharex=True, figsize=(12, 8))

for ax, scale in zip(axs, list(reversed(["D", "W", "M", "Q", "Y"]))):
  for year in [2014,2015,2016,2017,2018,2019,2020]:
      ax.axvline(x=datetime.datetime(year, 1, 1), ymin=0, ymax=1, alpha=0.6, color="gray", dashes=[2, 4])
      
  df_plot_ax = df_plot["Value"].resample(scale).sum().reset_index()
  df_plot_ax.columns = ["ds", "y"]
  ax.set_ylabel("EUR/" + scale)
  ax.plot(df_plot_ax["ds"], df_plot_ax["y"], 'o-', label="Total predicted sales (EUR)")

#axs[-1].set_xlabel("Days in prediction window")
display(fig)

# COMMAND ----------


