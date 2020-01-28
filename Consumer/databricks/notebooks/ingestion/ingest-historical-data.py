# Databricks notebook source
# Helper notebook to fetch historical data by launching a given notebook with
# {"YEAR": ..., "MONTH": ...} parameters ranging from a start-date up till 
# today's date.
#
# Run this when ingestion process changes (or a new ingestion process is added).
#
# Note that ingesting all historical data may take time. Thus it may be best to
# run this as a Databricks Job.

# COMMAND ----------

dbutils.widgets.text("SOURCE", "")
source = dbutils.widgets.get("SOURCE")
assert source in ["Google-Analytics", "Google-Ads"]

# COMMAND ----------

# Determine when data starts. This depends on data source.

if source == "Google-Analytics":
    START_MONTH = 5
    START_YEAR = 2018
    NOTEBOOK_PATH = "/Shared/branches/master/ingestion/google-analytics"

elif source == "Google-Ads":
    # From the Google Ads portal one can see that the first ads are from Q3 of 2007
    START_MONTH = 4
    START_YEAR = 2007
    NOTEBOOK_PATH = "/Shared/branches/master/ingestion/google-ads/google-ads-ingestion"
    
else:
    raise Exception("Unknown source: %s " % source)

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

def run_with_retry(path, timeout_seconds, arguments = {}, max_retries = 5):
  """
  Copy pasted from (with slight changes) from 
    https://docs.databricks.com/notebooks/notebook-workflows.html
  """
  num_retries = 0
  while True:
    try:
        return dbutils.notebook.run(path, timeout_seconds, arguments)
    except Exception as e:
        # Do not retry if quota is exceeded
        if "RateExceededError.RATE_EXCEEDED" in str(e):
            raise e
        if num_retries > max_retries:
            raise e
        else:
            print("Retrying error", e)
            num_retries += 1

def do_run(year, month, notebook_path):
    """
    Run given notebook with given {"YEAR": ..., "MONTH": ...} parameters
    """
    args = {"YEAR": str(year), "MONTH": str(month)}
    print(" * Ingesting for args = %s ..." % args)
    result = run_with_retry(path = notebook_path, 
                            timeout_seconds = 60 * 60, 
                            arguments = args)
    print("   Notebook result %s " % result)

# COMMAND ----------

def ingest_historical_data(start_year, start_month, notebook_path):
    import datetime
    today = datetime.date.today()

    year_month_pairs = get_year_month_pairs(start_year = start_year, start_month = start_month, 
                                            last_year = today.year, last_month = today.month)

    print("Ingesting data for (year, month)-pairs :", year_month_pairs)

    for year, month in year_month_pairs:
        do_run(year, month, notebook_path)
    
    print("Done")

# COMMAND ----------

ingest_historical_data(start_year = START_YEAR, 
                       start_month = START_MONTH, 
                       notebook_path = NOTEBOOK_PATH)

# COMMAND ----------

