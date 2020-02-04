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

def make_google_ads_gold(df_campaigns, df_keywords):
    """
    Convert campaign + keyword level data from RAW into usable GOLD table
    """
    df_keywords_lookup = create_keywords_lookup_table(df_keywords)
    return df_campaigns.join(df_keywords_lookup,
                             ["Campaign_ID", "query:start_date"],
                             how = "left")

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

write_to_gold(df_ads_gold, tablename = 'google-ads/monthly-campaigns-and-keywords', args = {})

# COMMAND ----------

