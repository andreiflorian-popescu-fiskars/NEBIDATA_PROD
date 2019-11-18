# Databricks notebook source
# This notebook requires that python packages apiclient and oauth2client are installed on the Databricks cluster
# Code based on the following example
# https://developers.google.com/analytics/devguides/reporting/core/v4/quickstart/service-py

import datetime, calendar

from pyspark.sql.types import StructField, StructType, StringType
import pyspark.sql.functions as f

from googleapiclient.discovery import build
from oauth2client.service_account import ServiceAccountCredentials

# COMMAND ----------

def get_runtime_parameters():
    for parameter_name in ["YEAR", "MONTH"]:
        dbutils.widgets.text(parameter_name, "")

    ARGS = {
        "YEAR": int(dbutils.widgets.get("YEAR")),
        "MONTH": int(dbutils.widgets.get("MONTH")),
    }
    
    print("Got runtime parameters", ARGS)
    return ARGS

ARGS = get_runtime_parameters()

# COMMAND ----------

authentication = {
    "type": "service_account",
    "project_id": "groovy-patrol-255906",
    "private_key_id": dbutils.secrets.get(scope="nebidatadev", key="api-google-analytics-private-key-id"),
    # Note: the private key should contain new lines, not escaped new lines. 
    "private_key": dbutils.secrets.get(scope="nebidatadev", key="api-google-analytics-private-key"),
    "client_email": dbutils.secrets.get(scope="nebidatadev", key="api-google-analytics-client-email"),
    "client_id": dbutils.secrets.get(scope="nebidatadev", key="api-google-analytics-client-id"),
    "auth_uri": "https://accounts.google.com/o/oauth2/auth",
    "token_uri": "https://oauth2.googleapis.com/token",
    "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
    "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/ga-api-integration%40groovy-patrol-255906.iam.gserviceaccount.com"
}

# COMMAND ----------

def initialize_analyticsreporting(authentication):
    """
    Initialize and return an Analytics Reporting API V4 service object.
    """
    scopes = ['https://www.googleapis.com/auth/analytics.readonly']
    credentials = ServiceAccountCredentials.from_json_keyfile_dict(authentication, scopes)
    return build('analyticsreporting', 'v4', credentials=credentials)

# COMMAND ----------

# Helper functions
def get_date_to_process(ARGS):
    return datetime.date(year=ARGS["YEAR"], month=ARGS["MONTH"], day=ARGS["DAY"])

def format_datetime(dtime):
    """
    Return datetime object as an "YYYY-MM-DD" string.
    """
    return dtime.strftime("%Y-%m-%d")

assert format_datetime(get_date_to_process({"YEAR": 2019, "MONTH": 1, "DAY": 2})) == "2019-01-02"

# COMMAND ----------

def get_report(analytics, view_id, start_date, end_date):
    """
    Queries the Analytics Reporting API V4 and returns the Analytics Reporting API v4 
    response.
    
    start_date, end_date: datetime objects.

    For a list of available metrics/dimensions, see:  
    https://ga-dev-tools.appspot.com/dimensions-metrics-explorer/
    """
    return analytics.reports().batchGet(
        body={
          'reportRequests': [
          {
            'viewId': view_id,
            'dateRanges': [
                {
                    'startDate': format_datetime(start_date), 
                    'endDate': format_datetime(end_date)
                }
            ],
            'metrics': [
                {'expression': 'ga:sessions'}, 
                {'expression': 'ga:users'},
                {'expression': 'ga:pageviews'},
                {'expression': 'ga:uniquePageviews'},
                {'expression': 'ga:transactionRevenue'},
                {'expression': 'ga:goalConversionRateAll'},
                {'expression': 'ga:bounceRate'},
                {'expression': 'ga:revenuePerTransaction'},
                {'expression': 'ga:uniquePurchases'},
                {'expression': 'ga:avgTimeOnPage'}
            ],
            'dimensions': [
                {'name': 'ga:country'},
                {'name': 'ga:browser'},
                {'name': 'ga:userGender'},
                {'name': 'ga:userAgeBracket'}
            ]
          }]
        }
    ).execute()

# COMMAND ----------

def get_dimension_names(report):
    col_data = report['columnHeader']
    dimension_names = map(lambda ga_name: 'dim:' + ga_name, col_data['dimensions'])
    return list(dimension_names)

def get_metric_names(report):
    col_data = report['columnHeader']
    metrics_names = map(lambda entry: 'metric:' + entry['name'], col_data['metricHeader']['metricHeaderEntries'])
    return list(metrics_names)

def get_metric_types(report):
    """
    Return list of metric types. Eg., string, integer, currency, percent.
    """
    col_data = report['columnHeader']
    metrics_types = map(lambda entry: entry['type'].lower(), col_data['metricHeader']['metricHeaderEntries'])
    return list(metrics_types)

def get_dimension_schema(report):
    """
    Return schema for dimension columns
    """
    return len(report['columnHeader']['dimensions']) * ['string']

def get_metrics_schema(report):
    """
    Return schema for metric columns
    """
    col_data = report['columnHeader']
    metrics_names = map(lambda entry: entry['type'], col_data['metricHeader']['metricHeaderEntries'])
    return list(metrics_names)

# COMMAND ----------

# Extract dimension/metrics values from one row of data

def get_dimension_values(row_data):
    return row_data['dimensions']

def get_metric_values(row_data):
    row_values = row_data['metrics']
    assert len(row_values) == 1
    return row_values[0]['values']

# COMMAND ----------

def parse_ga_data(response, start_dtime, end_dtime):
    reports = response['reports']
    assert len(reports) == 1
    report = reports[0]
    
    if report['data'].get('isDataGolden', False) is False:
        print("WARNING: Data is not golden. Result for this query may change in the future!")

    rows = report['data']['rows']        
    column_names = get_dimension_names(report) + get_metric_names(report)

    row_values = []
    for row_data in rows:
        row_values += [get_dimension_values(row_data) + get_metric_values(row_data)]
        
    # build list of types for columns
    column_types = []
    column_types += len(get_dimension_names(report)) * ['string']  # all dimension columns are strings
    column_types += get_metric_types(report)

    return column_names, column_types, row_values

# COMMAND ----------

def ingest_ga_reporting_data(authentication, start_date, end_date, view_id):
    print(" * Fetching data from Google Analytics v4 reporting API for view_id : %s" % view_id)
    print(" * Fetching for time period : %s ... %s" % (start_date, end_date))
    analytics = initialize_analyticsreporting(authentication)
    response = get_report(analytics, view_id, start_date, end_date)

    column_names, column_types, row_values = parse_ga_data(response, start_dtime, end_dtime) 

    print(" * Got total of %s rows" % len(row_values))

    # Create Spark data frame where all columns are strings
    schema = list(map(lambda col_name: StructField(col_name, StringType(), True), column_names))
    df = sqlContext.createDataFrame(row_values, StructType(schema))
    
    print(" * Recasting non-string columns ...")
    for column_name, column_type in zip(column_names, column_types):
        if column_type == 'string':
            pass
        elif column_type == 'integer':
            df = df.withColumn(column_name, f.col(column_name).cast('integer'))
        elif column_type == 'percent':
            # precision = 6 is total number of digits, scale=2 is decimals right of decimal point
            df = df.withColumn(column_name, f.col(column_name).cast('decimal(6, 2)'))
        elif column_type == 'currency':
            df = df.withColumn(column_name, f.col(column_name).cast('decimal(15, 2)'))
        elif column_type == 'time':
            df = df.withColumn(column_name, f.col(column_name).cast('decimal(6, 2)'))
        else:
            raise Exception("Unknown type %s for column %s" % (column_type, column_name))
    
    return df

# COMMAND ----------

def make_path(paths, ARGS):
    """
    Construct path to Datalake storage Gen1
    """
    assert isinstance(paths, list) and len(paths) > 1
    assert set(ARGS.keys()) == set(["YEAR", "MONTH"])
    
    for path in paths:
        assert isinstance(path, str)
    
    return 'dbfs:/mnt/dl1/%s/%04s/%02d/' % ("/".join(paths), ARGS['YEAR'], ARGS['MONTH'])
        
assert make_path(['a', 'b', 'c'], {"YEAR": 2019, "MONTH": 1}) == 'dbfs:/mnt/dl1/a/b/c/2019/01/'
assert make_path(['a', 'b'], {"YEAR": 2019, "MONTH": 11}) == 'dbfs:/mnt/dl1/a/b/2019/11/'

# COMMAND ----------

# See https://analytics.google.com/analytics/web/#/report-home/a114447865w170295041p176166230
  

views_to_fetch = {
    #"182611331": ["Iittala", "Finland", "Attribution"],
    "170115286": ["Iittala", "Finland", "Reporting"],
    #"182616184": ["Iittala", "International (excl FI and SE)", "Attribution"],
    "176162401": ["Iittala", "International (excl FI and SE)", "Reporting"],
    "170128918": ["Iittala", "Iittala", "Roll up", "Reporting"],
    #"182565093": ["Iittala", "Iittala", "Sweden", "Attribution"],
    "170133730": ["Iittala", "Sweden", "Reporting"],
    "170130470": ["Iittala", "International", "Unfiltered raw data"],
    "184681093": ["Iittala", "International (excl FI)", "ROW", "Reporting view"],
    #"176166230": ["Iittala", "ZZ", "Filter test view"]
}

# COMMAND ----------

# Notes: 
#  - Google Analytics has a 24-48 latency for processing data, see 
#    https://support.google.com/analytics/answer/1070983?hl=en#DataProcessingLatency 
#  - Start time for start date is 0:00, End time for end-date is 23:59, see
#    https://stackoverflow.com/questions/21303291/google-analytics-api-start-and-end-date
#  - The hours/minutes/seconds are not passed into API. 
#  - "There is no upper limit restriction for an end-date.", see
#    https://developers.google.com/analytics/devguides/reporting/core/v3/reference#startDate
#    IE., this can be in the future.
#
# Below we set start-date first day of given month. end-date = last day of given month

start_dtime = datetime.datetime(year=ARGS['YEAR'], month=ARGS['MONTH'], day=1, hour=0, minute=0, second=0)
end_dtime = start_dtime.replace(day=calendar.monthrange(year=ARGS['YEAR'], month=ARGS['MONTH'])[1], hour=23, minute=59, second=59)

# COMMAND ----------

for view_id, view_path in views_to_fetch.items():
    print()
    print(" *** ", view_id, view_path)
    df = ingest_ga_reporting_data(authentication, start_dtime, end_dtime, view_id)
    
    # add constant columns
    df = (df.withColumn('c:view_id', f.lit(view_id))
            .withColumn('c:start_date', f.lit(start_dtime))
            .withColumn('c:end_date', f.lit(end_dtime)))
  
    print(" * Example rows ...")
    df.show(25)
    df.printSchema()
    
    output_path = make_path(['google-analytics'] + view_path, ARGS)
    print("Output path", output_path)
    
    print("TODO: writing is disabled for now. Enable once path format and schema are confirmed.")
    #df.coalesce(1).write.parquet(output_path)

# COMMAND ----------

