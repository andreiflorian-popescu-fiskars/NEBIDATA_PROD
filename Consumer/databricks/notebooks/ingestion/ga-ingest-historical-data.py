# Databricks notebook source
# Ingest all historical data from Google Analytics
# This should be run if eg. the schema changes.

# COMMAND ----------

def get_year_month_pairs(start_year, start_month, last_year, last_month):
    """
    Return list of (year, month)-pairs between two given ranges (inclusive)
    """
    assert start_month in range(1, 12+1) and last_month in range(1, 12+1)
    
    current_year, current_month = start_year, start_month
    
    res = []
    while (current_year, current_month) <= (last_year, last_month):
        res += [(current_year, current_month)]

        # advance by one month
        current_month += 1
        if current_month > 12:
            current_year += 1
            current_month = 1

    return res
  
assert get_year_month_pairs(start_year = 2018, start_month = 5, last_year = 2018, last_month = 5) == [(2018, 5)]
assert get_year_month_pairs(start_year = 2018, start_month = 5, last_year = 2018, last_month = 6) == [(2018, 5), (2018, 6)]
assert get_year_month_pairs(start_year = 2018, start_month = 12, last_year = 2019, last_month = 2) == [(2018, 12), (2019, 1), (2019, 2)]
assert len(get_year_month_pairs(start_year = 2018, start_month = 2, last_year = 2019, last_month = 2)) == 13

# COMMAND ----------

def do_run(year, month, notebook_path):
    args = {"YEAR": str(year), "MONTH": str(month)}
    print(" * Ingesting for args = %s ..." % args)
    result = dbutils.notebook.run(notebook_path, 60 * 10, args)
    print("   Notebook result %s " % result)

# COMMAND ----------

def ingest_historical_data(start_year, start_month, notebook_path):
    import datetime
    today = datetime.date.today()

    year_month_pairs = get_year_month_pairs(start_year = start_year, start_month = start_month, 
                                            last_year = today.year, last_month = today.month)

    print("Ingesting data for (year, month)-pairs :", year_month_pairs)

    for (year, month) in year_month_pairs:
        do_run(year, month, notebook_path)
    
    print("Done")

# COMMAND ----------

NOTEBOOK_PATH = "/Shared/branches/master/ingestion/google-analytics"

ingest_historical_data(start_year = 2018, start_month = 5, notebook_path = NOTEBOOK_PATH)

# COMMAND ----------


