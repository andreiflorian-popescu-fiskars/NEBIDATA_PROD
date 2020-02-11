# Databricks notebook source
# MAGIC %run ./../common

# COMMAND ----------

def create_keywords_lookup_table(df_keywords):
    """
    Create lookup table:
       (campaign_id, month) -> list of keywords 

    Using the below query one can check that the number of keywords varies per month
    for the same Campaign_id:

        df_keywords_lookup = create_keywords_lookup_table(df_keywords)
        display(df_keywords_lookup.withColumn("nr_keywords", 
                                              f.size(f.col("Keywords")))
                                  .drop(f.col("Keywords")))
    """
    from pyspark.sql import functions as f

    df_keywords_lookup = (df_keywords
                          .groupBy(["Campaign_ID", "query:start_date"])
                          .agg(f.collect_set("Keyword").alias("Keywords")))

    assert set(df_keywords_lookup.dtypes) == set([
      ('Campaign_ID', 'bigint'),
      ('query:start_date', 'date'),
      ('Keywords', 'array<string>')
    ])

    return df_keywords_lookup

# COMMAND ----------

def convert_micros_columns_to_eur(df_input):
    """
    Convert columns recorded in micros to EUR:s
    
    The below is possible since all accounts use EUR as local currency. Please see the 
    documentation in the project wiki for futher details.
    """
    from pyspark.sql import functions as f
    from pyspark.sql.types import DecimalType

    def recast(col_name):
        return f.col(col_name).cast("Double") / f.lit(1000000)

    df = df_input
    for micros_column_name in ["Avg_CPM_micros", "Avg_CPC_micros", "Cost_micros"]:
        eur_column_name = micros_column_name.replace("_micros", "_EUR")
        df = df.withColumn(eur_column_name, recast(micros_column_name)).drop(micros_column_name)

    return df

# COMMAND ----------

def make_google_ads_gold(df_campaigns, df_keywords):
    """
    Convert campaign + keyword level data from RAW into usable GOLD table
    """
    df_keywords_lookup = create_keywords_lookup_table(df_keywords)
    df_micros = df_campaigns.join(df_keywords_lookup,
                                  ["Campaign_ID", "query:start_date"],
                                  how = "left")
    return convert_micros_columns_to_eur(df_micros)

# COMMAND ----------

# Read keyword + campaign data for all campaigns, all years, and all months
df_keywords = read_from_raw(tablename = 'google-ads/keywords/monthly-data/*/*/*/', args = {})
df_campaigns = read_from_raw(tablename = 'google-ads/campaigns/monthly-data/*/*/*/', args = {})

df_keywords.count(), df_campaigns.count()

# COMMAND ----------

display(df_keywords)

# COMMAND ----------

display(df_campaigns)

# COMMAND ----------

df_ads_gold = make_google_ads_gold(df_campaigns, df_keywords)

# COMMAND ----------

display(df_ads_gold)

# COMMAND ----------

df_ads_gold.printSchema()

# COMMAND ----------

write_to_gold(df_ads_gold, tablename = 'google-ads/monthly-campaigns-and-keywords', args = {})

# COMMAND ----------

