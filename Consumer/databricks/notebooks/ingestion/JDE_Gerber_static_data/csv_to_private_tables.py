# Databricks notebook source
# MAGIC %run ../../common

# COMMAND ----------

# For further comments regarding the JDE Gerber data, please see that wiki page
# https://dev.azure.com/Fiskars-DEV/Fiskars%20Data%20and%20Analytics/_wiki/wikis/Fiskars-Data-and-Analytics.wiki/262/Gerber-JDE-data-integration

# COMMAND ----------

# base path to directory with Gerber data in private data lake
gerber_base_path = "abfss://datacore@nedatacoredlstorageprod.dfs.core.windows.net/gerber/"

# To authenticate to the private data lake we need separate access key. 
spark.conf.set(
  "fs.azure.account.key.nedatacoredlstorageprod.dfs.core.windows.net",
  "<STORAGE ACCESS KEY HERE>")


# COMMAND ----------

def load_raw_jde_gerber_csv_file():
    return (
        spark
            .read
            .format('csv')
            .options(header='true', inferSchema='true', delimiter = ',')
            .load(f"{gerber_base_path}/JDEexport_transactions.csv")
    )

# COMMAND ----------

import pyspark.sql.functions as f

def parse_jde_data(df_raw_jde_data):
    """
    Parse JDE data in private data lake
      - Do minor adjustments to column names/schema
      - Normalize EMails-addresses so they are in lower case
    """
    from pyspark.sql.types import DateType
    
    result = df_raw_jde_data
    
    # Make columns easier to work with in pyspark
    for col_name in result.columns:
        result = result.withColumnRenamed(col_name, 
                                          col_name.replace(" to ", "To").replace(" ", "").replace("#", "").replace("-", ""))

    # normalize emails to lower case (as in salesforce)
    result = result.withColumn("EMail", f.lower(f.col("EMail")))
    
    # Rename some columns for better matching with salesforce data
    result = (result
        .withColumnRenamed("TransactionDate", "PurchaseDate")
        .withColumnRenamed("EMail", "Email") # match column name in Contact.csv file
        .withColumnRenamed("PO", "BasketID") # (PO = Purchase Order)
    )

    # re-cast PurchaseDate from string
    result = result.withColumn("PurchaseDate", f.to_date(f.col("PurchaseDate"), 'M/d/yyyy'))
    
    return result

# COMMAND ----------

df_raw_jde = load_raw_jde_gerber_csv_file().cache()

# COMMAND ----------

df_jde = parse_jde_data(df_raw_jde).cache()
display(df_jde)

# COMMAND ----------

def get_contact_table(df_jde):
    """
    Determine EMail -> contact information
    
    Since one email may have multiple contacts we pick the contact information from the last order.
    
    Thus, the result will have one row per email address.
    """
    
    df_result = df_jde.select(
        'PurchaseDate',    # keep this so we can pick latest address, but remove from final table
        'Email',
        'Name',
        'PhoneNumber',
        'BillToName',
        'BillToAddress1',
        'BillToAddress2',
        'BillToCity',
        'BillToState',
        'BillToZip',
        'BillToCountry',
        'ShipToName',
        'ShipToAddress1',
        'ShipToAddress2',
        'ShipToCity',
        'ShipToState',
        'ShipToZip',
        'ShipToCountry')
        
    return in_group_pick_first(df_result, group_by="EMail", order_by=f.col("PurchaseDate").desc()).drop("PurchaseDate")
    
df_contact = get_contact_table(df_jde).cache()

# COMMAND ----------

display(df_contact)

# COMMAND ----------

# MAGIC %md
# MAGIC 
# MAGIC # Basket table

# COMMAND ----------

def get_basket_table(df_jde):
    """
    Basket table.
    
    For each OrderID (and other group columns, see below) compute total price for that OrderID
    
    Note that group:ing by `BasketID` gives slightly few:er baskets. See wiki link above.
    """
    import pyspark.sql.functions as f

    basket_group_columns = [
        'Company',
        'Parent',
        'BasketID',
        'JDEOrder',
        'PurchaseDate',
        'EDIDoc',
        'Email']
    
    result = df_jde.selectExpr(*(basket_group_columns + ["Price"]))

    return (
        result.groupBy(*([f.col(col_name) for col_name in basket_group_columns]))
       .sum("Price")
       .withColumnRenamed("sum(Price)", "TotalPrice")
    )

df_basket = get_basket_table(df_jde).cache()

# COMMAND ----------

# Some BasketID:s appear multiple times, see wiki documentation for comments on this. 
# Below we remove duplicates (there were just ~22 BasketID:s that appeared multiple times)
df_basket = in_group_pick_first(df_basket, group_by="BasketID", order_by=f.col("JDEOrder").desc())

# COMMAND ----------

display(df_basket)

# COMMAND ----------

# MAGIC %md
# MAGIC # Basket-product table 

# COMMAND ----------

def get_basket_product_table(df_jde):
    """
    Basket-Product table
    """
    columns = [
        'Company',
        'Parent',
        'BasketID',
        'JDEOrder',
        'PurchaseDate',
        'EDIDoc',
        'Email',
        'Name',
        'ItemNumber',
        'Price',
        'QtyShipped'
    ]
    return df_jde.select(*columns)

df_basket_product = get_basket_product_table(df_jde).cache()

# COMMAND ----------

display(df_basket_product)

# COMMAND ----------

# MAGIC %md 
# MAGIC # Product table

# COMMAND ----------

def get_product_table(df_jde):
    """
    Here we only have JDE itemNumber. 
    
    In particular this is missing lots of features in the Salesforce data (like description, product name, 
    color, product category (multiple levels)).
    """
    columns = [
        'ItemNumber'
    ]
    return df_jde.select(*columns).dropDuplicates()

df_product = get_product_table(df_jde).cache()

# COMMAND ----------

# MAGIC %md
# MAGIC # Make summary of data

# COMMAND ----------

print("* * * * * * * Analysis of data * * * * * * *")

print("Min/max Purchase date in raw input data:")
for func in [f.min, f.max]:
    df_jde.select(func(f.col("PurchaseDate"))).show(1)

print("Total number of emails (not normalizing into lower case) :", df_raw_jde.select(f.col("`E-Mail`")).dropDuplicates().count())
print("Number of emails (when normalized into lower case)       :", df_jde.select(f.col("Email")).dropDuplicates().count())
print("Number of entries in contact table (same emails)         :", df_contact.count())
print("Number of entries in basket table                        :", df_basket.count())
print("Number of unique BasketID:s in data                      :", df_jde.select("BasketID").dropDuplicates().count()) 
print("Number of entries in basket-product table                :", df_basket_product.count())
print("Number of entries in product table                       :", df_product.count())
print("")

# COMMAND ----------

# MAGIC %md 
# MAGIC # Write tables to private datalake

# COMMAND ----------

print("Output path :", gerber_base_path)

# COMMAND ----------

dbutils.fs.ls(gerber_base_path)

# COMMAND ----------

write_parquet(df_contact, f"{gerber_base_path}/jde_contact.parqet")

# COMMAND ----------

write_parquet(df_basket, f"{gerber_base_path}/jde_basket.parqet")

# COMMAND ----------

write_parquet(df_basket_product, f"{gerber_base_path}/jde_basket_product.parqet")

# COMMAND ----------

write_parquet(df_product, f"{gerber_base_path}/jde_product.parqet")

# COMMAND ----------

# MAGIC %md
# MAGIC # Print schema templates

# COMMAND ----------

def print_schema_markdown(df, extra_columns = []):
    import pandas as pd
    from tabulate import tabulate
    df_pandas = pd.DataFrame(df.dtypes, columns=["Column Name", "Type"])
    for c in extra_columns:
        df_pandas[c] = len(df_pandas)*[""]
    print(tabulate(df_pandas, tablefmt="pipe", headers="keys", showindex=False))
    
print_schema_markdown(df_contact, extra_columns=["Private", "Public"])

# COMMAND ----------

print_schema_markdown(df_basket, extra_columns=["Private", "Public"])

# COMMAND ----------

print_schema_markdown(df_basket_product, extra_columns=["Private", "Public"])

# COMMAND ----------

print_schema_markdown(df_product, extra_columns=["Private", "Public"])

# COMMAND ----------

