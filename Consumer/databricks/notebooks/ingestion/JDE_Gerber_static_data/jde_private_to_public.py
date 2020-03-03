# Databricks notebook source
# MAGIC %run ../../common

# COMMAND ----------

import pyspark.sql.functions as f

# COMMAND ----------

# MAGIC %md
# MAGIC 
# MAGIC #### Purpose of this notebooks is to load Gerber data from parquet files in private data lake, anonymise the tables, and write anonymised tables to public data lake

# COMMAND ----------

# For further comments regarding the JDE Gerber data, please see that wiki page
# https://dev.azure.com/Fiskars-DEV/Fiskars%20Data%20and%20Analytics/_wiki/wikis/Fiskars-Data-and-Analytics.wiki/262/Gerber-JDE-data-integration

# COMMAND ----------

# Load daily snapshot of Salesforce data for creating (Email, Analytic_ID)-mapping first
# This data is updated daily.

spark.conf.set(
  "fs.azure.account.key.nedatacoredlstorageprod.dfs.core.windows.net",
  "<STORAGE ACCESS KEY HERE>")

# Load new salesforce contact information from private data lake
df_contact = (spark
           .read
           .format("csv")
           .option("delimiter", ";")
           .option("header", True)
           .load("abfss://datacore@nedatacoredlstorageprod.dfs.core.windows.net/salesforce/Contact.txt")).cache()

# Load CRM_ID <-> Email mapping table from private data lake
df_id_map = (spark
           .read
           .format("csv")
           .option("delimiter", ";")
           .option("header", True)
           .load("abfss://datacore@nedatacoredlstorageprod.dfs.core.windows.net/reference/id_map.csv")).cache()

# COMMAND ----------

display(df_id_map)

# COMMAND ----------

# Restrict salesforce contact info to Gerber-related contacts
df_contact.select("Marketing_Program__c").dropDuplicates().collect()

# COMMAND ----------

df_contact = df_contact.filter("Marketing_Program__c == 'Gerber'")

# COMMAND ----------

display(df_contact)

# COMMAND ----------

# MAGIC %md
# MAGIC # Monitor a data issue in Id_map table
# MAGIC 
# MAGIC As of 3.3.2020 the `Id-Map`-table contained `CRM_ID` values like 'Apt 308"', 'Apt 4"', '23"', etc. This might be due to a
# MAGIC parse error when loading CSV files

# COMMAND ----------

print("Rows in df_id_map table               : ", df_id_map.select("CRM_Id").count())
print("Unique CRM_Id:s in df_id_map table    : ", df_id_map.select("CRM_Id").dropDuplicates().count())

# COMMAND ----------

# Show rows with duplicate CRM_Id:s. As of 3.3.2020 this shows entries where eg. CRM_ID equals 'lorem ipsum"'
display(df_id_map.groupby("CRM_Id").count().filter("count > 1"))

# COMMAND ----------

# MAGIC %md 
# MAGIC # Create Email -> Analytic_Id lookup table

# COMMAND ----------

print("Total rows in contact table              : ", df_contact.count())
print("Rows with EMAIL=NULL in contact table    : ", df_contact.filter("Email IS NULL").count())

# COMMAND ----------

# Conversely (as of 3.3.2020), there are 667 emails that have been used in multiple accounts
df_contact.groupby("Email").agg(f.countDistinct("Id")).filter("count(DISTINCT Id) > 1").count()

# COMMAND ----------

# This is small when compared to total number of Gerber related emails/accounts
print("Total number of emails         : ", df_contact.select("Email").dropDuplicates().count())
print("Total number of customer Id:s  : ", df_contact.select("Id").dropDuplicates().count())

# COMMAND ----------

df_joined = (df_contact
             .filter("EMail is NOT NULL")
             .select(['Id', 'Email'])
             .join(df_id_map, 
                   on=f.col("id") == f.col("CRM_Id"), how="inner")
             .select(["Email", "Analytic_Id"])).cache()

print("rows in df_joined    ", df_joined.count())
assert df_contact.filter("Email IS NOT NULL").count() == df_joined.count()

# COMMAND ----------

display(df_joined)

# COMMAND ----------

# Some emails have been used for multiple accounts (see above)
print("Total number of emails         : ", df_joined.select("Email").dropDuplicates().count())
print("Total number of customer Id:s  : ", df_joined.select("Analytic_Id").dropDuplicates().count())

# COMMAND ----------

# Make the (Email, Analytic_Id)-relation unique. 
df_lookup = in_group_pick_first(df_joined, group_by="Email", order_by=f.col("Analytic_Id").desc()).cache()

assert df_lookup.select("Email").dropDuplicates().count() == df_lookup.select("Analytic_Id").dropDuplicates().count()

# COMMAND ----------

# MAGIC %md
# MAGIC # Load Gerber parquet files from private data lake 

# COMMAND ----------

# base path to directory with Gerber data in private data lake
gerber_base_path = "abfss://datacore@nedatacoredlstorageprod.dfs.core.windows.net/gerber/"

# COMMAND ----------

df_basket = spark.read.parquet(f"{gerber_base_path}/jde_basket.parqet")
df_basket_product = spark.read.parquet(f"{gerber_base_path}/jde_basket_product.parqet")
df_contact = spark.read.parquet(f"{gerber_base_path}/jde_contact.parqet")
df_product = spark.read.parquet(f"{gerber_base_path}/jde_product.parqet")

# COMMAND ----------

# MAGIC %md
# MAGIC # Anonymise data

# COMMAND ----------

def write_gerber_jde_to_raw(df, table):
    # Helper method to write Gerber data to prod-raw
    assert ".parquet" not in table
    tablename = f"gerber-static-jde-sales-data-2014-01-01-to-2019-10-29/{table}.parquet"
    write_to_raw(df, tablename, args={})
    
def anonymize(df_private, df_lookup, columns):
    print("Rows in input table                     : ", df_private.count())
    
    assert "Email" in df_private.columns
    
    df_result = (df_private
                 .join(df_lookup, on="Email", how="inner")
                 .select(*columns)
                ).cache()
    assert "Email" not in df_result.columns and "Name" not in df_result.columns
    print("Rows in output table (after inner join) : ", df_result.count())
    
    return df_result

# COMMAND ----------

# MAGIC %md
# MAGIC #### Write `jde_basket` table
# MAGIC 
# MAGIC This table contain **email data** that need to be pseudonymised

# COMMAND ----------

df_basket.dtypes

# COMMAND ----------

display(df_basket)

# COMMAND ----------

df_public_basket = anonymize(df_basket, df_lookup, columns = [
  "Analytic_ID",
  'Company',
  'Parent',
  'BasketID',
  'JDEOrder',
  'PurchaseDate', 
  "EDIDoc",
  'TotalPrice'])
del df_basket

# COMMAND ----------

df_public_basket.dtypes

# COMMAND ----------

display(df_public_basket)

# COMMAND ----------

write_gerber_jde_to_raw(df_public_basket, 'basket')
del df_public_basket

# COMMAND ----------

# MAGIC %md
# MAGIC #### Write `jde_basket_product` table
# MAGIC 
# MAGIC This table contain **name+email** data that need to be removed/pseudonymised

# COMMAND ----------

df_basket_product.dtypes

# COMMAND ----------

display(df_basket_product)

# COMMAND ----------

df_public_basket_product = anonymize(df_basket_product, df_lookup, columns = [
  "Analytic_ID",
  'BasketID',
  'PurchaseDate',
  'Company',
  'Parent',
  'JDEOrder',
  'EDIDoc',
  'ItemNumber',
  'QtyShipped',
  'Price'])
del df_basket_product

# COMMAND ----------

display(df_public_basket_product)

# COMMAND ----------

df_public_basket_product.dtypes

# COMMAND ----------

write_gerber_jde_to_raw(df_public_basket_product, 'basket_product')
del df_public_basket_product

# COMMAND ----------

# MAGIC %md
# MAGIC #### Write `jde_contact` table
# MAGIC 
# MAGIC This table contain **name+email+address data** that need to be removed/pseudonymised

# COMMAND ----------

df_contact.dtypes

# COMMAND ----------

display(df_contact)

# COMMAND ----------

df_public_contact = anonymize(df_contact, df_lookup, columns = [
  "Analytic_ID", 
  "BillToCity", "BillToState", "BillToZip", "BillToCountry",
  "ShipToCity", "ShipToState", "ShipToZip", "ShipToCountry"])
del df_contact

# COMMAND ----------

display(df_public_contact)

# COMMAND ----------

df_public_contact.dtypes

# COMMAND ----------

write_gerber_jde_to_raw(df_public_contact, 'contact')
del df_public_contact

# COMMAND ----------

# MAGIC %md
# MAGIC #### Write `jde_product` table
# MAGIC 
# MAGIC This table has **no email/personal data** and can be written as-is to the public data lake

# COMMAND ----------

display(df_product)

# COMMAND ----------

df_product.dtypes

# COMMAND ----------

df_product.count()

# COMMAND ----------

write_gerber_jde_to_raw(df_product, 'product')