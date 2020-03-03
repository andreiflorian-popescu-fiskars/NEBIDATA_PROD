# Databricks notebook source
import datetime, calendar

def get_runtime_parameters():
    for parameter_name in ["YEAR", "MONTH"]:
        dbutils.widgets.text(parameter_name, "")

    ARGS = {
        "YEAR": int(dbutils.widgets.get("YEAR")),
        "MONTH": int(dbutils.widgets.get("MONTH"))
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

def in_group_pick_first(df, group_by, order_by):
    """
    In `df` group by column `group_by` (provided as a string) and pick first element
    when each group is ordered according to `order_by`. For example: 
    
    > in_group_pick_first(df, group_by="A", order_by=f.col("B").desc())
      
    will for each A pick the row where B is highest. If there are multiple rows
    with the same value for B, the result is indeterminate as shown below:
    
    > df = sqlContext.createDataFrame([
       [1, 1, "foo_1"], 
       [1, 2, "foo_2"], 
       [2, 4, "foo_3"], 
       [2, 4, "foo_4"], 
       [2, 19, "foo_5"], 
       [3, 2, "foo_6"],
       [3, 2, "foo_7"]
    ], ['A', 'B','C'])
    
    > in_group_pick_first(df, group_by="A", order_by=f.col("B").desc())
    +---+---+-----+
    |  A|  B|    C|
    +---+---+-----+
    |  1|  2|foo_2|
    |  3|  2|foo_6|
    |  2| 19|foo_5|
    +---+---+-----+
    
    See: eg. https://stackoverflow.com/questions/45513959/pyspark-get-row-number-for-each-row-in-a-group
    """
    from pyspark.sql.window import Window
    import pyspark.sql.functions as f

    assert isinstance(group_by, str)
    assert "_row" not in df.columns
    
    # See eg. https://stackoverflow.com/questions/45513959/pyspark-get-row-number-for-each-row-in-a-group
    aggregation_window = Window.partitionBy(f.col(group_by)).orderBy(order_by)
    return (
        df.withColumn("_row", f.row_number().over(aggregation_window))
            .where(f.col("_row") == 1)
            .drop("_row")
    )

# COMMAND ----------

def log(*msgs):
    """
    Simple logger
    """
    import datetime, pytz
    
    d = datetime.datetime.now()
    timestamp = d.astimezone(pytz.timezone("Europe/Helsinki")).strftime("%Y-%m-%d %X")
    print(timestamp + " :", msgs)

# COMMAND ----------

def get_year_month_pairs(start_year, start_month, last_year, last_month):
    """
    Return list of (year, month)-pairs between two given ranges (inclusive)
    
    This is particularly useful when determining which months to ingest 
    when loading historical data. 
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

def make_azure_path(file_area, tablename, args):
    """
    Construct path to Datalake storage Gen1
    """ 
    assert file_area in set(["raw", "gold", "presentation"])
    # If tablename is created as an f-expression f"foo{variable}" there should 
    # be no brackets left in the result
    assert '{' not in tablename and '}' not in tablename
    
    path_components = ['dbfs:/mnt/root/consumerinsight', 'prod-%s' % file_area, tablename]
 
    if args.keys() == set():
        # no versioning of data in data lake
        pass
    elif args.keys() == set(['YEAR', 'MONTH']):
        # storage each month's data in its separate subdirectory
        path_components += ["%d" % args['YEAR'], "%02d" % args['MONTH']]
    else: 
        raise Exception("Unsupported date_params " + str(args))
    
    return "/".join(path_components)
        
assert make_azure_path(file_area = "raw", 
                       tablename = "contact", 
                       args = {}) == 'dbfs:/mnt/root/consumerinsight/prod-raw/contact'   
assert make_azure_path(file_area = "presentation", 
                       tablename = "contact", 
                       args = {"YEAR": 2019, "MONTH": 11}) == 'dbfs:/mnt/root/consumerinsight/prod-presentation/contact/2019/11'
assert make_azure_path(file_area = "raw", 
                       tablename = "contact", 
                       args = {"YEAR": 2019, "MONTH": 11}) == 'dbfs:/mnt/root/consumerinsight/prod-raw/contact/2019/11'   
assert make_azure_path(file_area = "gold", 
                       tablename = "contact", 
                       args = {"YEAR": 2019, "MONTH": 1}) == 'dbfs:/mnt/root/consumerinsight/prod-gold/contact/2019/01'

# COMMAND ----------

def write_parquet(df, output_path):
    df.coalesce(1).write.mode("overwrite").parquet(output_path)
    
def write_to_gold(df, tablename, args):
    """
    Write table to GOLD layer. 
    """
    write_parquet(df, make_azure_path(file_area = "gold", tablename = tablename, args = args))

# COMMAND ----------

def write_to_raw(df, tablename, args):
    """
    Write spark dataframe `df` to the `RAW` datalake area
    """
    write_parquet(df, make_azure_path(file_area = "raw", tablename = tablename, args = args))
    
def read_from_raw(tablename, args):
    """
    Read spark dataframe from the `RAW` datalake area
    """
    return spark.read.parquet(make_azure_path(file_area = "raw", tablename = tablename, args = args))

# COMMAND ----------

def print_error(f):
    """
    Convenience python decorator that ensures that a function's exceptions are printed.

    This is particularly useful with the retry library. Use for example as:

    @retry(wait_exponential_multiplier = 1 * 1000, 
           wait_exponential_max = 10 * 1000, 
           stop_max_attempt_number = 3)
    @print_error
    def f(x):
        print("Entering f")
        if x < 2:
            raise Exception("booh")
        else:
            return x+1

    f(1)
    """
    def wrapped_f(*args, **kwargs):
        try:
            return f(*args, **kwargs)
        except Exception as e:
            print(e)
            raise e
    return wrapped_f

# COMMAND ----------

def make_spark_df(array_of_dicts, column_names):
    """
    Convert an array of dicts (eg. [{"a": "1"}, {"a": "123"}]) into a Spark data frame.
    All values are required to be strings.
    
    `column_names`: list of column names. If `array_of_dicts` has zero entries, this list
    specifies the columns in the output data frame. When `array_of_dicts` has entries, 
    the column order is specified by `column_names`.
    """
    from pyspark.sql.types import StructField, StructType, StringType
    import pyspark.sql.functions as f
        
    # validate `array_of_dicts`: Values for all columns in `column_names` should be listed
    # for each row, and all values should be strings
    column_names_set = set(column_names)
    for entry in array_of_dicts:
        assert set(entry.keys()) == column_names_set, (set(entry.keys()), column_names_set)
        assert all([isinstance(x, str) for x in entry.values()])

    schema = list(map(lambda col_name: StructField(col_name, StringType(), True), list(column_names)))
    return sqlContext.createDataFrame(array_of_dicts, StructType(schema))
  
assert make_spark_df([], ["a", "b", "c"]).count() == 0
assert make_spark_df([], ["a", "b", "c"]).columns == ["a", "b", "c"]
assert make_spark_df([{"a": "123"}, {"a": "23"}], ["a"]).count() == 2
assert make_spark_df([{"a": "123"}, {"a": "23"}], ["a"]).columns == ["a"]