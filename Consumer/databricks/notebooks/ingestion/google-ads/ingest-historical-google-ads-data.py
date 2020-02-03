# Databricks notebook source
# Helper notebook to fetch historical Google AdWords data 

# COMMAND ----------

import datetime
from google-ads.google-ads-accounts import get_google_ads_accounts

# COMMAND ----------

# MAGIC %run ../../common

# COMMAND ----------

# MAGIC %run ./google-ads-accounts

# COMMAND ----------

get_google_ads_accounts()

# COMMAND ----------

def do_run(notebook_path, args):
    """
    Run given notebook with given {"YEAR": ..., "MONTH": ...} parameters
    """
    log(" * Ingesting for args = %s ..." % args)
    result = dbutils.notebook.run(path = notebook_path, 
                                  timeout_seconds = 3 * 60 * 60, # 3 hour timeout
                                  arguments = args)
    log("   Notebook result %s " % result)

# COMMAND ----------

def all_data_ok(google_ads_accounts, args):
    # Check if all accounts have data for a given date

    def has_data(account_id, args):
        try:
            read_from_raw(tablename = f'google-ads/keywords/monthly-data/{account_id}', args = args)
            return True
        except Exception as e:
            return False

    return all([has_data(account["account_id"], args) for account in google_ads_accounts])

# COMMAND ----------

def ingest_historical_google_adwords_data(google_ads_accounts):
    # From the Google Ads portal one can see that the first ads are from Q3 of 2007
    
    today = datetime.date.today()

    year_month_pairs = get_year_month_pairs(start_year = 2007, start_month = 4, 
                                            last_year = today.year, last_month = today.month)

    notebook_path = "/Shared/branches/master/ingestion/google-ads/google-ads-ingestion"

    for year, month in year_month_pairs:
        args = {"YEAR": year, "MONTH": month}

        # Check if data already exists
        if not all_data_ok(google_ads_accounts, args):
            do_run(notebook_path, args)
        else:
            log("All data already ingested for ", args)
    
ingest_historical_google_adwords_data(get_google_ads_accounts())

# COMMAND ----------

