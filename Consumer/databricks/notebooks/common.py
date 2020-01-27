# Databricks notebook source
import datetime, calendar

def get_runtime_parameters():
    for parameter_name in ["YEAR", "MONTH"]:
        dbutils.widgets.text(parameter_name, "")

    ARGS = {
        "YEAR": int(dbutils.widgets.get("YEAR")),
        "MONTH": int(dbutils.widgets.get("MONTH")),
    }
    
    assert ARGS["YEAR"] > 2000 
    assert 1 <= ARGS["MONTH"] and ARGS["MONTH"] <= 12
    
    print("Got runtime parameters", ARGS)
    return ARGS

# COMMAND ----------

def format_datetime(datetime_obj):
    """
    Return datetime object as an "YYYY-MM-DD" string.
    """
    return datetime_obj.strftime("%Y-%m-%d")

assert format_datetime(datetime.datetime(2019, 1, 2)) == "2019-01-02"

# COMMAND ----------

def get_month_start_and_end_datetimes(year, month):
    """
    For a given (year, month) return datetimes for beginning of month (00:00:00 of 1:st day) and
    and end of month (23:59:59 for last day).
    """
    # Set start-date first day of given month. end-date = last day of given month
    start_datetime = datetime.datetime(year = year, 
                                       month = month, 
                                       day=1, hour=0, minute=0, second=0)
    end_datetime = start_datetime.replace(day = calendar.monthrange(year = year, 
                                                                    month = month)[1], 
                                          hour=23, minute=59, second=59)
    return start_datetime, end_datetime

assert tuple(map(format_datetime, get_month_start_and_end_datetimes(year = 2019, month = 1))) == ("2019-01-01", "2019-01-31")
assert tuple(map(format_datetime, get_month_start_and_end_datetimes(year = 2019, month = 2))) == ("2019-02-01", "2019-02-28")
assert tuple(map(format_datetime, get_month_start_and_end_datetimes(year = 2020, month = 2))) == ("2020-02-01", "2020-02-29")

# COMMAND ----------

def make_path(paths, ARGS):
    """
    Construct path to Datalake storage Gen1
    """
    assert isinstance(paths, list) and len(paths) > 1
    assert set(ARGS.keys()) == set(["YEAR", "MONTH"])
    
    for path in paths:
        assert isinstance(path, str)
    
    return 'dbfs:/mnt/root/consumerinsight/%s/%04s/%02d/' % ("/".join(paths), ARGS['YEAR'], ARGS['MONTH'])
        
assert make_path(['a', 'b', 'c'], {"YEAR": 2019, "MONTH": 1}) == 'dbfs:/mnt/root/consumerinsight/a/b/c/2019/01/'
assert make_path(['a', 'b'], {"YEAR": 2019, "MONTH": 11}) == 'dbfs:/mnt/root/consumerinsight/a/b/2019/11/'

# COMMAND ----------

def make_azure_path(file_area, tablename, date_params):
    """
    Construct path to Datalake storage Gen1
    """ 
    assert file_area in set(["raw", "gold", "presentation"])
    
    # Only support for creating paths with no history (ie., no 
    # YYYY/MM/DD, nor YYYY/MM style paths)
    assert date_params == {}
    
    return 'dbfs:/mnt/root/consumerinsight/prod-%s/%s' % (file_area, tablename)
        
assert make_azure_path(file_area = "raw", tablename = "contact", date_params = {}) == 'dbfs:/mnt/root/consumerinsight/prod-raw/contact'    

# COMMAND ----------

def write_parquet(df, output_path):
    df.coalesce(1).write.mode("overwrite").parquet(output_path)
    
def write_to_gold(df, tablename):
    """
    For now do not support tables in gold with a history
    """
    write_parquet(df, make_azure_path(file_area = "gold", tablename = tablename, date_params = {}))

# COMMAND ----------


