# Databricks notebook source
from pyspark.storagelevel import StorageLevel
import pyspark.sql.functions as f
import numpy as np
import itertools

def load_csv(filepath):
    """
    Re. quote/escape options, see
    https://stackoverflow.com/questions/40413526/reading-csv-files-with-quoted-fields-containing-embedded-commas
    """
    return (
        spark
            .read
            .format('csv')
            .options(header='true', inferSchema='true', delimiter = ';', quote="\"", escape="\\")
            .load(filepath)
    )

# COMMAND ----------

df_basket0 = load_csv("dbfs:/mnt/dl1/basket.txt").persist(StorageLevel.MEMORY_AND_DISK)
df_contact0 = load_csv("dbfs:/mnt/dl1/contact.txt").persist(StorageLevel.MEMORY_AND_DISK)
df_email0 = load_csv("dbfs:/mnt/dl1/email.txt").persist(StorageLevel.MEMORY_AND_DISK)
df_basket_product0 = load_csv("dbfs:/mnt/dl1/Basket_Product__c.txt").persist(StorageLevel.MEMORY_AND_DISK)
df_product_metadata0 = load_csv("dbfs:/mnt/dl1/Product_Metadata__c.txt").persist(StorageLevel.MEMORY_AND_DISK)
df_channel0 = load_csv("dbfs:/mnt/dl1/Channel__c.txt").persist(StorageLevel.MEMORY_AND_DISK)

# COMMAND ----------

# Illustrate problem with the data. See this ticket:
# https://dev.azure.com/Fiskars-DEV/Fiskars%20Data%20and%20Analytics/_workitems/edit/457
for table_name in ['df_basket0', 'df_email0', 'df_basket_product0', 'df_product_metadata0', 'df_channel0']:
    print("---", table_name, "---")
    eval(table_name).groupBy("Id").count().filter("count > 1").show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC # Clean up columns that are mostly null

# COMMAND ----------

def drop_null_columns(df, threshold = 0.99):
    nr_rows = df.count()
    keep_columns = {}
    
    print(f"==== Nr columns in input table {len(df.columns)}")
    print(f"==== Dropping columns with null ratio > {threshold}, nr rows {nr_rows} ====")
    for col_name in df.columns:
        null_ratio = df.filter(f.col(col_name).isNull()).count() / nr_rows
        if null_ratio > threshold:
            print(f"{col_name} dropped".ljust(55) + f"(null ratio {null_ratio})")
            df = df.drop(col_name)
        else:
            keep_columns[col_name] = null_ratio

    print(f"==== {len(keep_columns)} columns left after clean-up ====")
    for col_name, null_ratio in keep_columns.items():
        print(f"{col_name} kept".ljust(54) + f" (null ratio {null_ratio}))")

    return df

# COMMAND ----------

df_basket = drop_null_columns(df_basket0)

# COMMAND ----------

df_contact = drop_null_columns(df_contact0)

# COMMAND ----------

df_email = drop_null_columns(df_email0)

# COMMAND ----------

df_basket_product = drop_null_columns(df_basket_product0)

# COMMAND ----------

df_product_metadata = drop_null_columns(df_product_metadata0)

# COMMAND ----------

df_channel = drop_null_columns(df_channel0)

# COMMAND ----------

for table_name in ['basket', 'contact', 'email', 'basket_product', 'product_metadata', 'channel']:
    dd0 = eval("df_" + table_name + "0")
    dd = eval("df_" + table_name)
    print(table_name, len(dd0.columns), len(dd.columns), dd.count())

# COMMAND ----------

# MAGIC %md
# MAGIC # View data

# COMMAND ----------

display(df_basket)

# COMMAND ----------

# The below *should* show zero rows for each table
# As of 3/2020 basket table show rows with Id = 'Apt. 413"'
for table_name in ['df_basket', 'df_email', 'df_basket_product', 'df_product_metadata', 'df_channel']:
    print("---", table_name, "---")
    eval(table_name).groupBy("Id").count().filter("count > 1").show(10)

# COMMAND ----------


df_join_basket = df_basket.selectExpr(
    "Id AS BasketId",
    # SEK, EUR
    "CurrencyIsoCode AS BasketCurrencyIsoCode",    
    # This is the correct timestamp, please see:
    # https://dev.azure.com/Fiskars-DEV/Fiskars%20Data%20and%20Analytics/_wiki/wikis/Fiskars-Data-and-Analytics.wiki/267/Notes-on-Salesforce-data
    "Date__c AS BasketTimestamp",
    # "Purchased", "Sold"
    "Basket_Type__c AS BasketType",
    # Id -- Join with Id-column in `df_channel`.
    "Channel__c AS ChannelId"
).repartition("BasketId")
#.filter('LENGTH(BasketId) == 18 AND NOT RLIKE(BasketId, " ")')

# COMMAND ----------

# TODO: The "length(BasketId) == 18" filter above fixes the duplicate problem
#df_join_basket.groupBy("BasketId").count().filter("count > 1").show(10)
df_join_basket.count(), df_join_basket.select("BasketId").dropDuplicates().count()

# COMMAND ----------

# Not relevant -- for now
#display(df_contact)

# COMMAND ----------

# Not relevant -- for now
# display(df_email)  

# COMMAND ----------

# === Note ====
#  - `Product_Line__c`  eg "AALTO", "KASTEHELMI", "TAIKA"
#  - `Value__c` can be negative
#
display(df_basket_product)

# COMMAND ----------

display(df_basket_product
        .filter("Product_Metadata__c == 'a0C58000003iiqVEAQ' AND CurrencyIsoCode == 'EUR'")
        .orderBy(["Value__c", "Amount__c"], ascending=[0, 0]))

# COMMAND ----------

df_join_basket_product = df_basket_product.selectExpr(
  "CurrencyIsoCode",
  "Basket__c AS BasketID",       # BasketID : to be joined w. `df_join_basket` 
  "Product_Metadata__c AS ProductMetadataId",
  "Value__c AS Value",
  "Amount__c AS Amount",
  "Product_Line__c AS ProductLine"
)

# COMMAND ----------

ids_in_basket         = df_join_basket.select("BasketId").dropDuplicates().toPandas()["BasketId"]
ids_in_basket_product = df_join_basket_product.select("BasketId").dropDuplicates().toPandas()["BasketId"]

print("Nr of unique BasketId:s found in basket-table          : ", len(set(ids_in_basket)))
print("Nr of unique BasketId:s found in basket_product-table  : ", len(set(ids_in_basket_product)))

print("Nr of unique BasketId:s found in basket-table, but not in basket_product-table: ", len(set(ids_in_basket) - set(ids_in_basket_product)))
print("Nr of unique BasketId:s found in basket_product-table, but not in basket-table: ", len(set(ids_in_basket_product)- set(ids_in_basket)))

del ids_in_basket, ids_in_basket_product

# COMMAND ----------

# First join: df_join_basket_product_w_basket_data
# left join gives same number of rows
# - Add `ChannelId` to `basket_product` table
# - Note .filter("CurrencyIsoCode != BasketCurrencyIsoCode") on result gives 1178 rows (as of 3/2020)
df_data_1 = (
  df_join_basket_product
      .join(df_join_basket, 
            "BasketId",
            how='left')
  .persist(StorageLevel.MEMORY_AND_DISK)
)

# COMMAND ----------

assert df_data_1.count() == df_join_basket_product.count()

# COMMAND ----------

display(df_data_1)

# COMMAND ----------

display(df_product_metadata)

# COMMAND ----------

df_join_product_metadata = df_product_metadata.selectExpr(
  "Id AS ProductMetadataId",
  "Name AS ProductName",
  "Brand__c AS Brand",
  "Business_Category__c AS ProductBusinessCategory",
  "Product_Hierarchy_Level_1__c AS ProductHierarchyLevel1",
  "Product_Hierarchy_Level_2__c AS ProductHierarchyLevel2",
  "Product_Hierarchy_Level_3__c AS ProductHierarchyLevel3"
)

# COMMAND ----------

assert df_join_product_metadata.select("ProductMetadataId").count() == df_join_product_metadata.select("ProductMetadataId").dropDuplicates().count()

# COMMAND ----------

# Add "Product metadata" to each purchase
df_data_2 = (
    df_data_1
        .join(df_join_product_metadata, 
              "ProductMetadataId",
              how="left")
        .persist(StorageLevel.MEMORY_AND_DISK)
)

# COMMAND ----------

display(df_data_2)

# COMMAND ----------

display(df_channel)

# COMMAND ----------

df_join_channel = df_channel.selectExpr(
  "Id AS ChannelId",
  "CurrencyIsoCode AS ChannelCurrencyIsoCode",
  "CreatedDate AS ChannelCreatedDate",
  "Channel_name__c AS ChannelName",
  "City__c AS ChannelCity",
  "Country__c AS ChannelCountry",
  "Currency__c AS ChannelCurrency",
  "Group__c AS ChannelGroup",
  "Is_Global__c AS ChannelIsGlobal",
  # Note: should probably be "Street_Address__c" in source data
  "Street_Adress__c AS ChannelStreetAddress",
  "Type__c AS ChannelType"
)

# COMMAND ----------

df_data_3 = (
    df_data_2
        .join(df_join_channel, "ChannelId", how="left")
        .persist(StorageLevel.MEMORY_AND_DISK)
)

# COMMAND ----------

display(df_data_3)

# COMMAND ----------

df_data_3 = df_data_3.withColumn("BasketTimestamp", f.to_timestamp(f.col("BasketTimestamp"), 'yyyy-MM-dd HH:mm:ss'))

# COMMAND ----------

def show_null_stats(df):
    nr_rows = df.count()

    for col_name, col_type in df.dtypes:
        null_ratio = df.filter(f.col(col_name).isNull()).count() / nr_rows
        print(f"{col_name} ".ljust(55) + col_type.ljust(20) + f"(null ratio {null_ratio})")
        
show_null_stats(df_data_3)

# COMMAND ----------

# See: https://docs.databricks.com/data/tables.html
df_data_3.write.mode("overwrite").saveAsTable("matias_joined_sales_data3")

# COMMAND ----------

df_data_3.count()

# COMMAND ----------


