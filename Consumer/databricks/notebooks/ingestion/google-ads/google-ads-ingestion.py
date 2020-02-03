# Databricks notebook source
# MAGIC %run ../../common

# COMMAND ----------

# This notebook requires the `googleads` python library to be installed on the cluster. 
# See: https://github.com/googleads/googleads-python-lib
from googleads import adwords

# Requires that "retrying" python package is installed on spark cluster
from retrying import retry

import pyspark.sql.functions as f

# COMMAND ----------

# Notes:
#
# - The fetch methods for are based on example codes from 
#   https://developers.google.com/adwords/api/docs/samples/python/reporting
#   The example codes are licensed under the Apache 2 license.
#
# - Google Ads is the new brand for Google Adwords. Both terms are used here. 
# 

# COMMAND ----------

def parse_csv_string(input_string):
    """
    Parse a CSV string (with a header row) into a list of dictionaries.

    All values are treated as strings, and strings may be quoted.
    """
    import csv
    from io import StringIO
    
    buff = StringIO(input_string)
    reader = csv.reader(buff)

    result = []
    firstline = None
    for line in reader:
        assert line is not None
        if firstline is None:
            firstline = line
        else:
            result += [dict(zip(firstline, line))]
    return result

assert parse_csv_string("""A,B,C
1234,abc,1
321,"a,b,c",2
""") == [{'A': '1234', 'B': 'abc', 'C': '1'}, {'A': '321', 'B': 'a,b,c', 'C': '2'}]

# COMMAND ----------

def get_ads_client(account_id):
    """
    Return a client to Google Ads authenticated to access data from given account_id.
    """
    yaml = f"""
adwords:
    developer_token: {dbutils.secrets.get(scope = "nebidatadev", 
                                          key = "api-google-adwords-developer-token")}
    client_customer_id: {account_id}
    client_id: {dbutils.secrets.get(scope = "nebidatadev", 
                                    key = "api-google-adwords-client-id")}
    client_secret: {dbutils.secrets.get(scope = "nebidatadev", 
                                        key = "api-google-adwords-client-secret")}
    refresh_token: {dbutils.secrets.get(scope = "nebidatadev", 
                                        key = "api-google-adwords-refresh-token")}
"""
    return adwords.AdWordsClient.LoadFromString(yaml)
    
assert get_ads_client("000-000-0000") != None # should not crash due to missing library

# COMMAND ----------

def rename_dict_key(a_dict, old_key, new_key):
    """
    Helper to rename a key in a dict
    """
    assert old_key in a_dict
    result = {**a_dict, new_key: a_dict[old_key]}
    del result[old_key]
    return result

assert rename_dict_key({"a": 1, "b": "xyz"}, "a", "a_new") == {"a_new": 1, "b": "xyz"}

def map_dict_key(a_dict, key, f):
    """
    Helper to apply a function `f` to the value of `key` in a dict `a_dict`
    """
    assert key in a_dict
    return {**a_dict, key: f(a_dict[key])}
  
assert map_dict_key({"a": 1, "b": "xyz"}, "a", lambda x: x+1) == {"a": 2, "b": "xyz"}

def _fix_row_data(entry):
    """
    Common helper method used by both campaign and keyword-level methods for
    adjusting column names and removing the percentage sign from conversion rate in 
    raw-row data returned by API.
    """
    # remove last %-character from conversion rate
    assert entry["Conv. rate"][-1] == "%"
    entry_fixed = map_dict_key(entry, "Conv. rate", lambda s: s[:-1])

    # add "micros" to columns with money type
    for money_column in ['Avg. CPM', 'Avg. CPC', 'Cost']:
        entry_fixed = rename_dict_key(entry_fixed, money_column, money_column + ' micros')

    return entry_fixed

# COMMAND ----------

@retry(wait_exponential_multiplier = 5 * 1000, 
       wait_exponential_max = 60 * 1000,
       stop_max_attempt_number = 10)
@print_error
def fetch_campaign_level_data(ads_client, start_date, end_date):
    """
    Fetch campaign level metrics for all campaigns queried during period.

    `ads_client`: API client initialized with account-id
    
    `start_date` and `end_date`: datetime.date objects.
      
    Returns data as a list of dictionaries with response data (and all values are returned 
    as strings). See `campaign_level_column_schema` for a list of columns and their 
    types.
      
    --------
    
    References:
    
    Listing all types and output formats for each column:
     - https://developers.google.com/adwords/api/docs/appendix/reports/campaign-performance-report
    
    In particular: all money columns are returned in micros (=account local currency/1000000).
     - https://developers.google.com/adwords/api/docs/guides/reporting#money 
    """
    
    assert isinstance(start_date, datetime.date)
    assert isinstance(end_date, datetime.date)
        
    report_downloader = ads_client.GetReportDownloader(version = 'v201809')

    report_query = (adwords.ReportQueryBuilder()
                    .Select('CampaignId', 'CampaignName', 'CampaignStatus', 
                            'Clicks', 'Impressions', 'Conversions', 
                            'ConversionRate', 'AverageCpm', 'AverageCpc', 'Cost')
                    .From('CAMPAIGN_PERFORMANCE_REPORT')
                    .During(start_date = start_date.strftime("%Y%m%d"), 
                            end_date = end_date.strftime("%Y%m%d"))
                    .Build())
    
    array_of_dicts = parse_csv_string(report_downloader.DownloadReportAsStringWithAwql(
        report_query, 'CSV',
        skip_report_header = True,
        skip_column_header = False, 
        skip_report_summary = True,
        include_zero_impressions = False))

    return [_fix_row_data(entry) for entry in array_of_dicts]
  
def campaign_level_column_schema():
    """
    Return the schema of response returned by `fetch_campaign_level_data`.
    """
    return [
        {'column_name': 'Campaign ID',       'column_type': 'long'},
        # = the "Campaign" field is the Campaign Name
        {'column_name': 'Campaign',          'column_type': 'string'},   
        # Possible values for "Campaign state" are "enabled", "unknown", "paused", "removed".
        {'column_name': 'Campaign state',    'column_type': 'string'},
        {'column_name': 'Clicks',            'column_type': 'long'},
        {'column_name': 'Impressions',       'column_type': 'long'},
        {'column_name': 'Conversions',       'column_type': 'double'},
        # Note: AdWords API returns conversion rate in format "x.xx". Above we remove the 
        # percentage sign from the result so these can be recast into doubles. From
        # the documentation it is unclear how conversion rates above 9.99% are formatted.
        {'column_name': 'Conv. rate',        'column_type': 'double'},
        # The below three columns have type "Money" in the API reference (see link above).
        # Money is represented in "micros" (= local currency (defined in account) * 1000000).
        # We keep these columns as long:s in the RAW layer.
        {'column_name': 'Avg. CPM micros',   'column_type': 'long'},
        {'column_name': 'Avg. CPC micros',   'column_type': 'long'},
        {'column_name': 'Cost micros',       'column_type': 'long'}
    ]

# COMMAND ----------

def fix_schema(df, column_schema):
    """
    `df` is spark data frame where all columns have string type.

    This function returns a new spark dataframe where `df` is modified according to the
    following rules:

     - *Column types* are recast as specified in `column_schema`.
     - *Column names* are modified accoring to the following rules:
        - Dots are removed and spaces are replaced with "_". The reason is twofold. 
            (1) Dots need to be escaped in spark (see below and 
                https://stackoverflow.com/questions/44367019)
            (2) ",;{}()\n\t= and space are special characters in Parquet schema", see 
                ParquetSchemaConverter.scala in https://github.com/apache/spark
    """
    def recast_column(df, column_name, new_type):
        # Backticks are required to escape dots in column name. See
        # See: https://stackoverflow.com/questions/44367019
        return df.withColumn(column_name, f.col("`%s`" % column_name).cast(new_type))

    df_out = df

    for column_data in column_schema:
        column_name, new_type = column_data["column_name"], column_data["column_type"]
        
        df_out = recast_column(df_out, column_name, new_type)
        df_out = df_out.withColumnRenamed(column_name, column_name.replace(".", "").replace(" ", "_"))

    return df_out

# COMMAND ----------

def create_ads_raw_spark_df(account_id, date_params, fetch_function, column_schema):
    """
    This method is common driver for fetching either campaign or keyword-level data Google Ads.
    The output is spark dataframe to be stored as-is to the data lake RAW layer.

    Steps:
      - Determine query-period
      - Fetch data from Google Ads API
      - Adjust column names/content of raw data
      - Convert into spark data frame and rename/recast columns
      - Add constant columns with query parameters

    """
    assert isinstance(account_id, str)
    year, month = date_params["year"], date_params["month"]
    
    print(" * Determining first/last day to query ...")
    start_dtime, end_dtime = get_month_start_and_end_datetimes(year, month)
    start_date = start_dtime.date()
    end_date = end_dtime.date()
    
    print(" * Querying data for period %s ... %s" % (start_date, end_date))

    print(" * Querying data into python array of dicts ...")
    ads_client = get_ads_client(account['account_id'])
    row_values = fetch_function(ads_client, start_date = start_date, 
                                            end_date = end_date)
    print(" * Google Ads API returned %s rows" % len(row_values))

    print(" * Converting data into spark data frame ...")
    df = make_spark_df(row_values, column_names = [x["column_name"] for x in column_schema])

    print(" * Fixing schema/column names ...")
    df = fix_schema(df, column_schema)

    print(" * Adding constant columns with query parameters")
    df = (df.withColumn('query:account_id', f.lit(account_id))
            .withColumn('query:start_date', f.lit(start_date))
            .withColumn('query:end_date', f.lit(end_date)))

    df.printSchema()
    df.show(5)
    
    return df

# COMMAND ----------

# MAGIC %run ./google-ads-accounts

# COMMAND ----------

args = get_runtime_parameters()

# Note: In the future we will likely also pass in other parameters to the ARGS-parameter. 
# Eg. run environment (test/prod/dev) and branch name. So, in the future date_params != ARGS.
date_params = {"year": args["YEAR"], "month": args["MONTH"]}

# COMMAND ----------

for account in get_google_ads_accounts():
    print()
    print(" **** Fetching campaign level data for ", account, " *****")
    df = create_ads_raw_spark_df(account["account_id"],
                                 date_params = date_params,
                                 fetch_function = fetch_campaign_level_data,
                                 column_schema = campaign_level_column_schema())
    
    # validate schema of output data
    assert set(df.dtypes) == set([
        ('Campaign_ID', 'bigint'),
        ('Campaign', 'string'),
        ('Campaign_state', 'string'),
        ('Clicks', 'bigint'),
        ('Impressions', 'bigint'),
        ('Conversions', 'double'),
        ('Conv_rate', 'double'),
        ('Avg_CPM_micros', 'bigint'),
        ('Avg_CPC_micros', 'bigint'),
        ('Cost_micros', 'bigint'),
        ('query:account_id', 'string'),
        ('query:start_date', 'date'),
        ('query:end_date', 'date')
    ])
    
    print(" Writing result to data lake ...")
    write_to_raw(df, tablename = f'google-ads/campaigns/monthly-data/{account["account_id"]}', args = args)

print("Done")

# COMMAND ----------

def fetch_keyword_level_data(client, start_date, end_date):
    """
    This function is copy-pasted and almost the same as `fetch_campaign_level_data` above 
    but fetches keyword-level data instead of campaign-level data. 
    
    For a reference of queried features, see:
    
    https://developers.google.com/adwords/api/docs/appendix/reports/criteria-performance-report
    """
    assert isinstance(start_date, datetime.date)
    assert isinstance(end_date, datetime.date)

    report_downloader = client.GetReportDownloader(version = 'v201809')

    report_query = (adwords.ReportQueryBuilder()
                    .Select('CampaignId', 'CampaignName', 'CampaignStatus', 
                            'CriteriaType', 'Criteria', 'Impressions', 'Clicks', 'Cost', 
                            'AverageCpm', 'AverageCpc', 'ConversionRate', 'Conversions')
                    .From('CRITERIA_PERFORMANCE_REPORT')
                    .Where('CriteriaType').EqualTo('KEYWORD')
                    .During(start_date=start_date, end_date=end_date)
                    .Build())

    array_of_dicts = parse_csv_string(report_downloader.DownloadReportAsStringWithAwql(
        report_query, 'CSV',
        skip_report_header = True,  # no pre-csv content description
        skip_column_header = False, # return column names on first line
        skip_report_summary = True, # no last line-summary
        include_zero_impressions = False))

    array_of_dicts_fixed = []
    for entry in array_of_dicts:
        entry_fixed = _fix_row_data(entry)
        
        # do some further fixes specific to keyword-level data:
        del entry_fixed['Criteria Type'] # this is always "Keyword", see filter in query
        entry_fixed = rename_dict_key(entry_fixed, 'Keyword / Placement', 'Keyword')
        
        array_of_dicts_fixed += [entry_fixed]
    
    return array_of_dicts_fixed

def keyword_level_column_schema():
    # Schema of response. We return these in case the response is empty.
    # See `campaign_level_column_schema()` for further comments about the other fields.
    return [
        {'column_name': 'Campaign ID',       'column_type': 'long'},
        {'column_name': 'Campaign',          'column_type': 'string'},   
        {'column_name': 'Campaign state',    'column_type': 'string'},
        # ** `Keyword` column is not present in campaign-level data **
        {'column_name': 'Keyword',           'column_type': 'string'},
        {'column_name': 'Clicks',            'column_type': 'long'},
        {'column_name': 'Impressions',       'column_type': 'long'},
        {'column_name': 'Conversions',       'column_type': 'double'},
        {'column_name': 'Conv. rate',        'column_type': 'double'},
        {'column_name': 'Avg. CPM micros',   'column_type': 'long'},
        {'column_name': 'Avg. CPC micros',   'column_type': 'long'},
        {'column_name': 'Cost micros',       'column_type': 'long'}
    ]

def _test_schema_relation():
    """
    Validate that the keyword-level data has same columns as campaign-level data plus a keyword column. 
    """
    def to_tuple_list(schema):
        # convert schema into list of tuples listing (column-name, column-type)
        # Unlike a list of dicts, a list of tuples can be compared into a set for comparison.
        return [(col['column_name'], col['column_type']) for col in schema]

    schema1 = set(to_tuple_list(keyword_level_column_schema()))
    schema2 = set(to_tuple_list(campaign_level_column_schema()) + [('Keyword', 'string')])
    assert schema1 == schema2

_test_schema_relation()

# COMMAND ----------

for account in get_google_ads_accounts():
    print()
    print(" **** Fetching keyword level data for ", account, " *****")
    df = create_ads_raw_spark_df(account["account_id"],
                                 date_params = date_params,
                                 fetch_function = fetch_keyword_level_data,
                                 column_schema = keyword_level_column_schema())

    # Validate output schema
    assert set(df.dtypes) == set([
        ('Campaign_ID', 'bigint'), 
        ('Campaign', 'string'), 
        ('Campaign_state', 'string'),
        ('Keyword', 'string'),
        ('Clicks', 'bigint'),
        ('Impressions', 'bigint'),
        ('Conversions', 'double'),
        ('Conv_rate', 'double'),
        ('Avg_CPM_micros', 'bigint'),
        ('Avg_CPC_micros', 'bigint'),
        ('Cost_micros', 'bigint'),
        ('query:account_id', 'string'),
        ('query:start_date', 'date'),
        ('query:end_date', 'date')
    ])
    
    print(" Writing result to data lake ...")
    write_to_raw(df, tablename = f'google-ads/keywords/monthly-data/{account["account_id"]}', args = args)

print("Done")

# COMMAND ----------

